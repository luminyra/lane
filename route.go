package lane

import (
	"cmp"
	"context"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// route is a compiled Route of one snapshot.
type route struct {
	p       *Proxy
	cfg     Route
	handler http.Handler // serve, wrapped by Options.Wrap
	headers []HeaderMatch

	targets  []target
	total    uint64              // sum of the split weights
	clusters map[string]*cluster // of the snapshot, for WithCluster

	segments          int // path segments the pattern matches
	prefix            bool
	rewrite           string // decoded
	rewriteRaw        string // escaped
	requestOp, respOp *headerOp
	retry             *retryRule
}

type target struct {
	cluster *cluster
	upto    uint64 // cumulative weight
}

type retryRule struct {
	attempts   int
	perTry     time.Duration
	statuses   []int
	codes      uint32 // bit per gRPC code
	anyMethod  bool
	bufferSize int
	backoff    time.Duration
}

const (
	defaultRetryAttempts = 2
	defaultRetryBuffer   = 64 << 10
	defaultBackoff       = 10 * time.Millisecond
)

func (p *Proxy) newRoute(cfg Route, clusters map[string]*cluster) (*route, error) {
	rt := &route{p: p, cfg: cfg, clusters: clusters, requestOp: compileHeaders(cfg.RequestHeaders), respOp: compileHeaders(cfg.ResponseHeaders)}
	for _, h := range cfg.Match.Headers {
		h.Name = http.CanonicalHeaderKey(h.Name)
		rt.headers = append(rt.headers, h)
	}
	if cfg.Cluster != "" {
		rt.targets = []target{{cluster: clusters[cfg.Cluster]}}
	}
	for _, s := range cfg.Split {
		if s.Weight > 0 {
			rt.total += uint64(s.Weight)
			rt.targets = append(rt.targets, target{clusters[s.Cluster], rt.total})
		}
	}
	var pattern string
	pattern, rt.prefix = cfg.pattern()
	rt.segments = strings.Count(pattern, "/")
	if cfg.Rewrite.Prefix != "" {
		rt.rewrite = cfg.Rewrite.Prefix
		rt.rewriteRaw = (&url.URL{Path: rt.rewrite}).EscapedPath()
	}
	if c := cfg.Retry; c != nil {
		r := &retryRule{
			attempts:   orDefault(c.Attempts, defaultRetryAttempts),
			perTry:     c.PerTryTimeout,
			statuses:   c.Statuses,
			anyMethod:  c.AllowNonIdempotent,
			bufferSize: orDefault(c.BufferBytes, defaultRetryBuffer),
			backoff:    orDefault(c.Backoff, defaultBackoff),
		}
		if len(r.statuses) == 0 {
			r.statuses = []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout}
		}
		for _, name := range c.GRPCCodes {
			code, _ := grpcCode(name)
			r.codes |= 1 << code
		}
		r.codes = cmp.Or(r.codes, 1<<14) // UNAVAILABLE
		rt.retry = r
	}
	rt.handler = http.HandlerFunc(rt.serve)
	if p.opts.Wrap != nil {
		h, err := p.opts.Wrap(cfg.clone(), rt.handler)
		if err != nil {
			return nil, err
		}
		if h != nil {
			rt.handler = h
		}
	}
	return rt, nil
}

type clusterKey struct{}

// WithCluster returns a copy of ctx with which a request goes to the cluster
// of that name, in place of its route's cluster or split. It is how
// middleware that Options.Wrap attaches chooses a cluster from what a route
// cannot match on, such as who the caller turned out to be. The request keeps
// its route: the route's rewrites, header rules, timeouts and retries apply,
// and the cluster's own balancing, health and limits.
//
// The choice also holds for the internal routes that a handler reaches with
// [Proxy.ServeRoute] and a request of ctx, such as the calls of a transcoder.
// A name that no cluster of the configuration has is ignored, and the route
// chooses as it would without it; an empty name removes a choice.
func WithCluster(ctx context.Context, cluster string) context.Context {
	return context.WithValue(ctx, clusterKey{}, cluster)
}

func (rt *route) pickCluster(r *http.Request) *cluster {
	if name, ok := r.Context().Value(clusterKey{}).(string); ok && name != "" {
		if c := rt.clusters[name]; c != nil {
			return c
		}
	}
	if len(rt.targets) == 1 {
		return rt.targets[0].cluster
	}
	var n uint64
	if key, ok := rt.splitKey(r); ok {
		// The name keeps two routes from putting the same users on their
		// small shares.
		n = hashString(rt.cfg.Name+"\x00"+key) % rt.total
	} else {
		n = rand.Uint64N(rt.total)
	}
	i, _ := slices.BinarySearchFunc(rt.targets, n+1, func(t target, n uint64) int { return cmp.Compare(t.upto, n) })
	return rt.targets[i].cluster
}

// splitKey returns the value that keeps r on its share of the split.
func (rt *route) splitKey(r *http.Request) (string, bool) {
	switch by := rt.cfg.SplitBy; {
	case by == nil:
	case by.Header != "":
		v := r.Header.Get(by.Header)
		return v, v != ""
	case by.Cookie != "":
		v, ok := cookieValue(r.Header, by.Cookie)
		return v, ok && v != ""
	case by.ClientIP:
		v := clientIP(r, rt.p.opts.TrustedProxies)
		return v, v != ""
	}
	return "", false
}

// rewritePath replaces the matched part of the path of u, which starts as a
// copy of the client's.
func (rt *route) rewritePath(u *url.URL) {
	if rt.rewrite == "" {
		return
	}
	var raw string
	if u.RawPath != "" {
		// An escaped slash would shift the segments of the escaped path.
		if escaped := u.EscapedPath(); strings.Count(escaped, "/") == strings.Count(u.Path, "/") {
			raw = rt.replace(escaped, rt.rewriteRaw)
		}
	}
	u.Path, u.RawPath = rt.replace(u.Path, rt.rewrite), raw
}

func (rt *route) replace(path, with string) string {
	if !rt.prefix {
		return with
	}
	i := 0
	for range rt.segments {
		j := strings.IndexByte(path[i+1:], '/')
		if j < 0 {
			i = len(path)
			break
		}
		i += 1 + j
	}
	rest := path[i:]
	if rest == "" {
		return with
	}
	return strings.TrimSuffix(with, "/") + rest
}
