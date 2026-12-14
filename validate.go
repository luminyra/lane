package lane

import (
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans"
	"github.com/luminyra/veto"
)

const maxAttempts = 8

// Validate reports every invalid setting at once as a *veto.Error whose
// violations name fields by their YAML keys, such as
// "routes[2].match.prefix". [Proxy.Apply] calls it, and additionally checks
// what only the Proxy knows, such as discoverer names.
func (c Config) Validate() error {
	v := &validator{}
	clusters := make(map[string]bool, len(c.Clusters))
	for i := range c.Clusters {
		cl := &c.Clusters[i]
		at := "clusters[" + strconv.Itoa(i) + "]"
		switch {
		case cl.Name == "":
			v.add(at+".name", "REQUIRED", "is required")
		case clusters[cl.Name]:
			v.add(at+".name", "DUPLICATE", "is used by another cluster")
		}
		clusters[cl.Name] = true
		v.cluster(at, cl)
	}
	names := make(map[string]bool, len(c.Routes))
	for i := range c.Routes {
		r := &c.Routes[i]
		at := "routes[" + strconv.Itoa(i) + "]"
		switch {
		case r.Name == "":
			v.add(at+".name", "REQUIRED", "is required")
		case names[r.Name]:
			v.add(at+".name", "DUPLICATE", "is used by another route")
		}
		names[r.Name] = true
		v.route(at, r, clusters)
	}
	if len(v.err.Violations) == 0 {
		return nil
	}
	return &v.err
}

type validator struct{ err veto.Error }

func (v *validator) add(field, reason, message string) {
	if len(v.err.Violations) == 100 {
		v.err.Omitted++
		return
	}
	v.err.Violations = append(v.err.Violations, veto.Violation{Field: field, Reason: reason, Message: message})
}

func (v *validator) notNegative(field string, d time.Duration) {
	if d < 0 {
		v.add(field, "TOO_SMALL", "must not be negative")
	}
}

func (v *validator) count(field string, n int) {
	if n < 0 {
		v.add(field, "TOO_SMALL", "must not be negative")
	}
}

func (v *validator) route(at string, r *Route, clusters map[string]bool) {
	if by := r.SplitBy; by != nil {
		set := 0
		for _, ok := range []bool{by.Header != "", by.Cookie != "", by.ClientIP} {
			if ok {
				set++
			}
		}
		switch {
		case len(r.Split) == 0:
			v.add(at+".split_by", "CONFLICT", "needs split")
		case set != 1:
			v.add(at+".split_by", "INVALID_FORMAT", "needs exactly one of header, cookie and client_ip")
		}
	}
	if m := r.Match; r.Internal && (len(m.Hosts)+len(m.Methods)+len(m.Headers) > 0 || m.Path != "" || m.Prefix != "") {
		v.add(at+".match", "CONFLICT", "an internal route matches no requests")
	}
	for i, h := range r.Match.Hosts {
		name := strings.TrimPrefix(h, "*.")
		if name == "" || strings.ContainsAny(name, "*/ ") || hasPort(name) {
			v.add(at+".match.hosts["+strconv.Itoa(i)+"]", "INVALID_FORMAT", `must be a host name or "*." and a domain, without a port`)
		}
	}
	if r.Match.Path != "" && r.Match.Prefix != "" {
		v.add(at+".match.prefix", "CONFLICT", "excludes path")
	}
	v.pattern(at+".match.path", r.Match.Path)
	v.pattern(at+".match.prefix", r.Match.Prefix)
	for i, m := range r.Match.Methods {
		if !isToken(m) || m != strings.ToUpper(m) {
			v.add(at+".match.methods["+strconv.Itoa(i)+"]", "INVALID_FORMAT", "must be an upper-case method")
		}
	}
	for i, h := range r.Match.Headers {
		f := at + ".match.headers[" + strconv.Itoa(i) + "]"
		if !isToken(h.Name) {
			v.add(f+".name", "INVALID_FORMAT", "must be a header name")
		}
		if h.Value != "" && h.Prefix != "" {
			v.add(f+".prefix", "CONFLICT", "excludes value")
		}
	}

	switch {
	case r.Cluster == "" && len(r.Split) == 0:
		v.add(at+".cluster", "REQUIRED", "or split is required")
	case r.Cluster != "" && len(r.Split) > 0:
		v.add(at+".split", "CONFLICT", "excludes cluster")
	case r.Cluster != "" && !clusters[r.Cluster]:
		v.add(at+".cluster", "UNKNOWN", "names no cluster")
	}
	var total uint64
	for i, s := range r.Split {
		if !clusters[s.Cluster] {
			v.add(at+".split["+strconv.Itoa(i)+"].cluster", "UNKNOWN", "names no cluster")
		}
		total += uint64(s.Weight)
	}
	if len(r.Split) > 0 && (total == 0 || total > 1<<31) {
		v.add(at+".split", "OUT_OF_RANGE", "weights must add up to between 1 and 2^31")
	}

	if p := r.Rewrite.Prefix; p != "" && (p[0] != '/' || strings.ContainsAny(p, "?#{} \r\n")) {
		v.add(at+".rewrite.prefix", "INVALID_FORMAT", "must be a path starting with /")
	}
	if h := r.Rewrite.Host; h != "" {
		if strings.ContainsAny(h, "/ \r\n") {
			v.add(at+".rewrite.host", "INVALID_FORMAT", "must be a host")
		}
		if r.Rewrite.EndpointHost {
			v.add(at+".rewrite.endpoint_host", "CONFLICT", "excludes host")
		}
	}
	v.headerRules(at+".request_headers", r.RequestHeaders)
	v.headerRules(at+".response_headers", r.ResponseHeaders)
	v.notNegative(at+".timeout", r.Timeout)
	v.notNegative(at+".stream_timeout", r.StreamTimeout)
	v.notNegative(at+".idle_timeout", r.IdleTimeout)
	v.notNegative(at+".response_header_timeout", r.ResponseHeaderTimeout)

	p := r.Retry
	if p == nil {
		return
	}
	at += ".retry"
	if p.Attempts < 0 || p.Attempts > maxAttempts {
		v.add(at+".attempts", "OUT_OF_RANGE", "must be from 1 to 8")
	}
	v.notNegative(at+".per_try_timeout", p.PerTryTimeout)
	v.notNegative(at+".backoff", p.Backoff)
	if p.BufferBytes < 0 || p.BufferBytes > 64<<20 {
		v.add(at+".buffer_bytes", "OUT_OF_RANGE", "must be from 0 to 64 MiB")
	}
	for i, s := range p.Statuses {
		if s < 400 || s > 599 {
			v.add(at+".statuses["+strconv.Itoa(i)+"]", "OUT_OF_RANGE", "must be an error status")
		}
	}
	for i, s := range p.GRPCCodes {
		if c, ok := grpcCode(s); !ok || c == trans.OK {
			v.add(at+".grpc_codes["+strconv.Itoa(i)+"]", "UNKNOWN", `must be a gRPC code such as "UNAVAILABLE"`)
		}
	}
}

// grpcCode returns the code with the google.rpc.Code spelling s.
func grpcCode(s string) (trans.Code, bool) {
	for c := trans.OK; c <= trans.Unauthenticated; c++ {
		if strings.EqualFold(c.String(), s) {
			return c, true
		}
	}
	return 0, false
}

func (v *validator) pattern(field, p string) {
	if p == "" {
		return
	}
	if p[0] != '/' || strings.ContainsAny(p, "?#") {
		v.add(field, "INVALID_FORMAT", "must be a path starting with /")
		return
	}
	for seg := range strings.SplitSeq(p[1:], "/") {
		if strings.ContainsAny(seg, "{}") && (len(seg) < 3 || seg[0] != '{' || strings.IndexByte(seg, '}') != len(seg)-1 || strings.Count(seg, "{") != 1) {
			v.add(field, "INVALID_FORMAT", `parameters must be whole segments such as "{id}"`)
		}
		if seg == "." || seg == ".." {
			v.add(field, "INVALID_FORMAT", "must not contain dot segments")
		}
	}
}

func (v *validator) headerRules(at string, h HeaderRules) {
	check := func(field, name string) {
		switch {
		case !isToken(name):
			v.add(field, "INVALID_FORMAT", "must be a header name")
		case isReserved(http.CanonicalHeaderKey(name)):
			v.add(field, "RESERVED", "is managed by the proxy")
		}
	}
	for _, m := range []struct {
		key    string
		values map[string]string
	}{{".set.", h.Set}, {".add.", h.Add}} {
		for name, value := range m.values {
			check(at+m.key+name, name)
			if strings.ContainsAny(value, "\r\n\x00") {
				v.add(at+m.key+name, "INVALID_FORMAT", "must not contain line breaks")
			}
		}
	}
	for i, name := range h.Remove {
		check(at+".remove["+strconv.Itoa(i)+"]", name)
	}
}

// isReserved reports whether the proxy itself manages the header.
func isReserved(canonical string) bool {
	return isHopByHop(canonical) || canonical == "Host" || canonical == "Content-Length"
}

func (v *validator) cluster(at string, c *Cluster) {
	switch c.Protocol {
	case "", HTTP1, H2:
	case H2C:
		if c.TLS {
			v.add(at+".tls", "CONFLICT", "h2c is HTTP/2 without TLS; use protocol h2")
		}
	default:
		v.add(at+".protocol", "ONE_OF", "must be http1, h2 or h2c")
	}
	if c.Discovery != nil {
		if len(c.Endpoints) > 0 {
			v.add(at+".discovery", "CONFLICT", "excludes endpoints")
		}
		if c.Discovery.Discoverer == "" {
			v.add(at+".discovery.discoverer", "REQUIRED", "is required")
		}
		if c.Discovery.Service == "" {
			v.add(at+".discovery.service", "REQUIRED", "is required")
		}
	} else if len(c.Endpoints) == 0 {
		v.add(at+".endpoints", "REQUIRED", "or discovery is required")
	}
	seen := make(map[string]bool, len(c.Endpoints))
	for i, e := range c.Endpoints {
		f := at + ".endpoints[" + strconv.Itoa(i) + "]"
		switch {
		case !validAddress(e.Address):
			v.add(f+".address", "INVALID_FORMAT", "must be a host:port")
		case seen[e.Address]:
			v.add(f+".address", "DUPLICATE", "is listed twice")
		}
		seen[e.Address] = true
	}

	lb := c.LoadBalancing
	switch lb.Policy {
	case "", RoundRobin, Random, LeastRequest, PeakEWMA:
	case RingHash:
		if lb.HashHeader == "" && lb.HashCookie == "" && !lb.HashClientIP {
			v.add(at+".load_balancing", "REQUIRED", "ring_hash needs hash_header, hash_cookie or hash_client_ip")
		}
	default:
		v.add(at+".load_balancing.policy", "ONE_OF", "must be round_robin, random, least_request, peak_ewma or ring_hash")
	}
	if lb.HashHeader != "" && !isToken(lb.HashHeader) {
		v.add(at+".load_balancing.hash_header", "INVALID_FORMAT", "must be a header name")
	}
	if lb.HashCookie != "" && !isToken(lb.HashCookie) {
		v.add(at+".load_balancing.hash_cookie", "INVALID_FORMAT", "must be a cookie name")
	}

	if h := c.HealthCheck; h != nil {
		f := at + ".health_check"
		switch h.Type {
		case "", HTTPCheck:
			if h.Path != "" && h.Path[0] != '/' {
				v.add(f+".path", "INVALID_FORMAT", "must start with /")
			}
		case GRPCCheck:
			if c.Protocol != H2 && c.Protocol != H2C {
				v.add(f+".type", "CONFLICT", "a gRPC check needs protocol h2 or h2c")
			}
		default:
			v.add(f+".type", "ONE_OF", "must be http or grpc")
		}
		v.notNegative(f+".interval", h.Interval)
		v.notNegative(f+".timeout", h.Timeout)
		v.count(f+".unhealthy_threshold", h.UnhealthyThreshold)
		v.count(f+".healthy_threshold", h.HealthyThreshold)
	}
	if o := c.Outlier; o != nil {
		if err := outlierConfig(o).Validate(); err != nil {
			v.add(at+".outlier", "INVALID_VALUE", err.Error())
		}
	}
	if !(c.PanicThreshold >= 0 && c.PanicThreshold <= 1) {
		v.add(at+".panic_threshold", "OUT_OF_RANGE", "must be from 0 to 1")
	}
	v.count(at+".max_requests", c.MaxRequests)
	if err := budgetConfig(c.RetryBudget).Validate(); err != nil {
		v.add(at+".retry_budget", "INVALID_VALUE", err.Error())
	}
	v.notNegative(at+".connection.connect_timeout", c.Connection.ConnectTimeout)
	v.notNegative(at+".connection.idle_timeout", c.Connection.IdleTimeout)
	v.count(at+".connection.max_idle_per_endpoint", c.Connection.MaxIdlePerEndpoint)
	v.count(at+".connection.max_per_endpoint", c.Connection.MaxPerEndpoint)
}

func outlierConfig(o *Outlier) resil.OutlierConfig[*endpoint] {
	return resil.OutlierConfig[*endpoint]{
		ConsecutiveFailures: o.ConsecutiveFailures, FailureRate: o.FailureRate, MinRequests: o.MinRequests,
		Interval: o.Interval, BaseEjection: o.BaseEjection, MaxEjection: o.MaxEjection,
		MaxEjectedFraction: o.MaxEjectedFraction,
	}
}

func budgetConfig(b RetryBudget) resil.RetryBudgetConfig {
	return resil.RetryBudgetConfig{Ratio: b.Ratio, MinPerSecond: b.MinPerSecond, Window: b.Window}
}

func validAddress(a string) bool {
	host, port, err := net.SplitHostPort(a)
	if err != nil || host == "" || strings.ContainsAny(host, "/ \r\n") {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0
}

func hasPort(host string) bool {
	_, _, err := net.SplitHostPort(host)
	return err == nil
}

// isToken reports whether s is an RFC 9110 token.
func isToken(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !('a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0) {
			return false
		}
	}
	return true
}
