package lane

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/netip"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/disc"
	"github.com/luminyra/veto"
)

// ErrClosed is returned by Apply after Close.
var ErrClosed = errors.New("lane: proxy is closed")

const defaultDiscoveryWait = 2 * time.Second

// Options configures a [Proxy]. The zero value is valid.
type Options struct {
	// Discoverers are the sources of endpoints that clusters name in
	// Discovery.Discoverer.
	Discoverers map[string]disc.Discoverer
	// TLS holds the client TLS configuration of clusters by cluster name,
	// such as private roots or a client certificate. A cluster with an
	// entry connects with TLS.
	TLS map[string]*tls.Config
	// Wrap, when set, wraps the handler of each route, at every Apply, to
	// attach middleware such as authentication, rate limits or CORS; it can
	// read route.Plugins. It may return next itself. An error fails the
	// Apply. Since it runs again on each reload, keep state that must
	// survive one, such as a rate limiter, outside the returned handler.
	Wrap func(route Route, next http.Handler) (http.Handler, error)
	// Observer, when set, is told of every request.
	Observer Observer
	// TrustedProxies are the peers whose forwarding headers are believed.
	// From them, Forwarded, X-Real-Ip, True-Client-Ip, Cf-Connecting-Ip and
	// every X-Forwarded-* header pass through; X-Forwarded-For is extended
	// with the peer's address, and X-Forwarded-Host and X-Forwarded-Proto
	// are set only when missing. From other peers all of those headers are
	// removed, and X-Forwarded-For, X-Forwarded-Host and X-Forwarded-Proto
	// are set to the peer's address, the Host and the scheme. Behind trusted
	// peers the client's address, as ClientIP hashing sees it, is the
	// rightmost X-Forwarded-For address that is not one of them.
	TrustedProxies []netip.Prefix
	// ErrorMessage, when set, chooses what the client is told about a
	// response the proxy makes itself, such as in the language the request
	// asks for. reason names the failure, such as "NO_ROUTE" or
	// "UPSTREAM_TIMEOUT", and message is the English text, which it returns
	// to keep. The result is the detail of the problem, or the grpc-message
	// of a gRPC call; status and code do not change. It is not called for
	// responses of an upstream. [ErrorMessages] lists the reasons.
	ErrorMessage func(r *http.Request, reason, message string) string
	// Logger receives health changes, ejections and discovery failures. The
	// default is slog.Default.
	Logger *slog.Logger
	// DiscoveryWait is how long Apply waits for the first endpoints of a new
	// discovered cluster before using it. The default is 2s; a negative
	// value does not wait.
	DiscoveryWait time.Duration
}

// Proxy is a layer 7 reverse proxy. It is an http.Handler, safe for
// concurrent use. Create one with [New], give it its routes with
// [Proxy.Apply], and [Proxy.Close] it when done.
type Proxy struct {
	opts    Options
	logger  *slog.Logger
	buffers conc.BufferPool
	current atomic.Pointer[snapshot]

	// ctx ends when the proxy closes, which ends upgraded connections.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex // serializes Apply and Close
	closed bool
}

// snapshot is one applied configuration.
type snapshot struct {
	tls      map[string]*tls.Config
	router   *router
	internal map[string]*route // the internal routes, by name
	clusters map[string]*cluster
}

// New returns a Proxy with no routes, which answers 503 until the first
// Apply.
func New(opts Options) *Proxy {
	p := &Proxy{opts: opts, logger: opts.Logger}
	p.opts.TLS = maps.Clone(opts.TLS)
	p.opts.Discoverers = maps.Clone(opts.Discoverers)
	p.opts.TrustedProxies = slices.Clone(opts.TrustedProxies)
	if p.logger == nil {
		p.logger = slog.Default()
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	return p
}

// Apply validates cfg, builds it off the request path and switches to it
// atomically. Requests in flight finish on the configuration they started
// with. A cluster whose configuration is unchanged keeps its connections,
// health and balancer state. On error the current configuration stays.
func (p *Proxy) Apply(cfg Config) error {
	return p.apply(cfg, p.opts.TLS)
}

// ApplyWithTLS applies cfg with the supplied cluster TLS configurations
// instead of Options.TLS for this snapshot. The map is copied. Supply a
// new immutable *tls.Config to rotate a cluster's credentials.
func (p *Proxy) ApplyWithTLS(cfg Config, configs map[string]*tls.Config) error {
	return p.apply(cfg, maps.Clone(configs))
}

func (p *Proxy) apply(cfg Config, configs map[string]*tls.Config) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrClosed
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("lane: invalid config: %w", err)
	}
	if err := p.checkOptions(cfg, configs); err != nil {
		return fmt.Errorf("lane: invalid config: %w", err)
	}
	var old map[string]*cluster
	var oldTLS map[string]*tls.Config
	if s := p.current.Load(); s != nil {
		old = s.clusters
		oldTLS = s.tls
	}
	next := &snapshot{tls: configs, clusters: make(map[string]*cluster, len(cfg.Clusters)), internal: map[string]*route{}}
	var created []*cluster
	for _, cc := range cfg.Clusters {
		cc = cc.clone()
		if prev := old[cc.Name]; prev != nil && oldTLS[cc.Name] == configs[cc.Name] && reflect.DeepEqual(prev.cfg, cc) {
			next.clusters[cc.Name] = prev
			continue
		}
		var d disc.Discoverer
		if cc.Discovery != nil {
			d = p.opts.Discoverers[cc.Discovery.Discoverer]
		}
		c := newCluster(cc, configs[cc.Name], d, p.logger)
		next.clusters[cc.Name] = c
		created = append(created, c)
	}
	routes := make([]*route, 0, len(cfg.Routes))
	for _, rc := range cfg.Routes {
		rt, err := p.newRoute(rc.clone(), next.clusters)
		if err != nil {
			for _, c := range created {
				c.cancel()
			}
			return fmt.Errorf("lane: route %q: %w", rc.Name, err)
		}
		if rc.Internal {
			next.internal[rc.Name] = rt
			continue
		}
		routes = append(routes, rt)
	}
	next.router = newRouter(routes)

	for _, c := range created {
		c.run(old[c.cfg.Name])
	}
	p.awaitEndpoints(created)
	p.current.Store(next)
	for name, c := range old {
		if next.clusters[name] != c {
			p.retire(c)
		}
	}
	return nil
}

// checkOptions reports the settings of cfg that the Options cannot serve.
func (p *Proxy) checkOptions(cfg Config, configs map[string]*tls.Config) error {
	v := &validator{}
	for i, c := range cfg.Clusters {
		at := "clusters[" + strconv.Itoa(i) + "]"
		if c.Discovery != nil && p.opts.Discoverers[c.Discovery.Discoverer] == nil {
			v.add(at+".discovery.discoverer", "UNKNOWN", "names no discoverer in Options")
		}
		if c.Protocol == H2C && configs[c.Name] != nil {
			v.add(at+".protocol", "CONFLICT", "h2c excludes the TLS configuration in Options")
		}
	}
	if len(v.err.Violations) == 0 {
		return nil
	}
	return &veto.Error{Violations: v.err.Violations, Omitted: v.err.Omitted}
}

// awaitEndpoints waits until new clusters know their endpoints, so that a
// reload does not leave a moment with none.
func (p *Proxy) awaitEndpoints(created []*cluster) {
	wait := cmp.Or(p.opts.DiscoveryWait, defaultDiscoveryWait)
	if wait < 0 {
		return
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for _, c := range created {
		select {
		case <-c.ready:
		case <-timer.C:
			p.logger.Warn("lane: no endpoints discovered yet", slog.String("cluster", c.cfg.Name))
			return
		}
	}
}

func (p *Proxy) retire(c *cluster) {
	c.retire()
	p.wg.Go(c.drain)
}

// Close stops discovery and health checks, ends upgraded connections and
// closes idle upstream connections. Requests in flight finish; requests that
// arrive afterwards get 503. Shut down the server that calls the Proxy first.
func (p *Proxy) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	p.cancel()
	if s := p.current.Swap(nil); s != nil {
		for _, c := range s.clusters {
			p.retire(c)
		}
	}
	p.wg.Wait()
	return nil
}
