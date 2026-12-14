package lane

import (
	"maps"
	"slices"
	"time"
)

// Config is the routing table and the upstreams of a [Proxy]. Its tags let
// github.com/luminyra/conf and YAML or JSON decoders fill it, and [Config.Validate]
// reports every problem in it at once. [Proxy.Apply] takes a copy, so the
// caller may change a Config afterwards.
type Config struct {
	Routes   []Route   `yaml:"routes" json:"routes"`
	Clusters []Cluster `yaml:"clusters" json:"clusters"`
}

// Route sends the requests that Match describes to a cluster. Exactly one of
// Cluster and Split must be set. Durations of zero mean no limit.
type Route struct {
	// Name identifies the route in errors, observations and Options.Wrap.
	// It is required and unique.
	Name string `yaml:"name" json:"name"`
	// Priority orders routes before their specificity does: a route with a
	// higher priority is tried first. The default is 0.
	Priority int   `yaml:"priority" json:"priority"`
	Match    Match `yaml:"match" json:"match"`
	// Internal keeps the route from matching requests: only
	// [Proxy.ServeRoute] reaches it, by name. An internal route has no Match.
	Internal bool `yaml:"internal" json:"internal"`

	// Cluster names the cluster that serves the route.
	Cluster string `yaml:"cluster" json:"cluster"`
	// Split divides the route's requests among clusters by weight.
	Split []WeightedCluster `yaml:"split" json:"split"`
	// SplitBy, when set, keeps the requests that share a value on the same
	// share of Split, so that a user stays on one version of a service.
	// Requests without the value are divided at random.
	SplitBy *SplitKey `yaml:"split_by" json:"split_by"`

	Rewrite         Rewrite     `yaml:"rewrite" json:"rewrite"`
	RequestHeaders  HeaderRules `yaml:"request_headers" json:"request_headers"`
	ResponseHeaders HeaderRules `yaml:"response_headers" json:"response_headers"`

	// Timeout limits a plain HTTP exchange from its arrival until the
	// response has been sent. It does not apply to gRPC calls, protocol
	// upgrades such as WebSocket, or Server-Sent Events responses, which
	// StreamTimeout limits instead.
	Timeout time.Duration `yaml:"timeout" json:"timeout"`
	// StreamTimeout limits the whole life of a gRPC call, an upgraded
	// connection or an SSE response.
	StreamTimeout time.Duration `yaml:"stream_timeout" json:"stream_timeout"`
	// IdleTimeout ends an exchange in which no body byte has moved in either
	// direction for this long.
	IdleTimeout time.Duration `yaml:"idle_timeout" json:"idle_timeout"`
	// ResponseHeaderTimeout limits each attempt until the upstream's response
	// headers arrive. Note that a gRPC server may send them only with its
	// first message.
	ResponseHeaderTimeout time.Duration `yaml:"response_header_timeout" json:"response_header_timeout"`

	// Retry, when set, retries failed requests.
	Retry *RetryPolicy `yaml:"retry" json:"retry"`

	// Plugins holds settings that lane does not interpret, for the
	// middleware that Options.Wrap attaches, such as authentication or rate
	// limits.
	Plugins map[string]any `yaml:"plugins" json:"plugins"`
}

// Match selects requests. Every condition that is set must hold; a Match with
// none selects every request.
type Match struct {
	// Hosts are exact host names, such as "api.example.com", or wildcards,
	// such as "*.example.com", which match any subdomain but not
	// example.com itself. Ports are ignored. Empty means any host.
	Hosts []string `yaml:"hosts" json:"hosts"`
	// Path matches the whole path. A segment such as "{id}" matches any one
	// non-empty segment. At most one of Path and Prefix may be set.
	Path string `yaml:"path" json:"path"`
	// Prefix matches the path and everything below it, on segment
	// boundaries: "/api" matches "/api" and "/api/users" but not "/apix".
	// A trailing slash is ignored. It may hold "{id}" segments.
	Prefix string `yaml:"prefix" json:"prefix"`
	// Methods are the accepted methods. Empty means any.
	Methods []string `yaml:"methods" json:"methods"`
	// Headers must all match.
	Headers []HeaderMatch `yaml:"headers" json:"headers"`
}

// HeaderMatch matches a request header. With neither Value nor Prefix, the
// header only has to be present.
type HeaderMatch struct {
	Name   string `yaml:"name" json:"name"`
	Value  string `yaml:"value" json:"value"`
	Prefix string `yaml:"prefix" json:"prefix"`
}

// WeightedCluster is one share of a split route.
type WeightedCluster struct {
	Cluster string `yaml:"cluster" json:"cluster"`
	// Weight is the cluster's share. Zero sends it no traffic.
	Weight uint32 `yaml:"weight" json:"weight"`
}

// SplitKey names what keeps a request on its share of a split. Exactly one of
// its fields is set.
type SplitKey struct {
	// Header and Cookie name a request header or cookie.
	Header string `yaml:"header" json:"header"`
	Cookie string `yaml:"cookie" json:"cookie"`
	// ClientIP uses the client's address, as Options.TrustedProxies tells it.
	ClientIP bool `yaml:"client_ip" json:"client_ip"`
}

// Rewrite changes a request before it is forwarded.
type Rewrite struct {
	// Prefix replaces the part of the path that the route's Path or Prefix
	// matched; "/" removes it. Empty leaves the path alone.
	Prefix string `yaml:"prefix" json:"prefix"`
	// Host replaces the Host header. By default the client's Host is kept.
	Host string `yaml:"host" json:"host"`
	// EndpointHost sends the address of the chosen endpoint as the Host
	// header. It excludes Host.
	EndpointHost bool `yaml:"endpoint_host" json:"endpoint_host"`
}

// HeaderRules changes headers: first Remove, then Set, then Add.
type HeaderRules struct {
	Set    map[string]string `yaml:"set" json:"set"`
	Add    map[string]string `yaml:"add" json:"add"`
	Remove []string          `yaml:"remove" json:"remove"`
}

// RetryPolicy retries a request on another endpoint. A request that never got
// a connection is retried whatever its method, since the upstream cannot have
// seen it. Every other retry needs an idempotent method, or AllowNonIdempotent,
// and a request body that fits BufferBytes. Nothing is retried once the
// response has started. The cluster's retry budget bounds retries as a share
// of requests.
type RetryPolicy struct {
	// Attempts is the total number of attempts, the first included, from 1
	// to 8. Zero means 2.
	Attempts int `yaml:"attempts" json:"attempts"`
	// PerTryTimeout limits each attempt until response headers arrive.
	PerTryTimeout time.Duration `yaml:"per_try_timeout" json:"per_try_timeout"`
	// Statuses are the response statuses retried. Empty means 502, 503 and
	// 504.
	Statuses []int `yaml:"statuses" json:"statuses"`
	// GRPCCodes are the gRPC status codes, such as "UNAVAILABLE", retried
	// when the upstream reports them before any message (a trailers-only
	// response). Empty means UNAVAILABLE.
	GRPCCodes []string `yaml:"grpc_codes" json:"grpc_codes"`
	// AllowNonIdempotent also retries methods such as POST and PATCH, which
	// includes every gRPC call.
	AllowNonIdempotent bool `yaml:"allow_non_idempotent" json:"allow_non_idempotent"`
	// BufferBytes is how much of a request body is kept to replay it. Zero
	// means 64 KiB. A longer body is forwarded but not retried.
	BufferBytes int `yaml:"buffer_bytes" json:"buffer_bytes"`
	// Backoff is the delay before the first retry; it doubles, with jitter,
	// up to ten times this. Zero means 10ms.
	Backoff time.Duration `yaml:"backoff" json:"backoff"`
}

// Protocol is the protocol spoken to a cluster's endpoints.
type Protocol string

// The protocols of a cluster.
const (
	HTTP1 Protocol = "http1" // HTTP/1.1, the default; over TLS when Cluster.TLS is set
	H2    Protocol = "h2"    // HTTP/2 over TLS
	H2C   Protocol = "h2c"   // HTTP/2 without TLS, as gRPC servers in a mesh use
)

// Cluster is a set of endpoints that serve the same thing. Its endpoints are
// either listed in Endpoints or found through Discovery.
type Cluster struct {
	// Name identifies the cluster. It is required and unique, and is the key
	// of Options.TLS.
	Name     string   `yaml:"name" json:"name"`
	Protocol Protocol `yaml:"protocol" json:"protocol"`

	Endpoints []Endpoint `yaml:"endpoints" json:"endpoints"`
	Discovery *Discovery `yaml:"discovery" json:"discovery"`

	// TLS connects with TLS. It is implied by protocol h2 and by an entry in
	// Options.TLS.
	TLS bool `yaml:"tls" json:"tls"`
	// ServerName is the name verified in endpoint certificates and sent as
	// SNI. By default it is the endpoint's host.
	ServerName string `yaml:"server_name" json:"server_name"`

	LoadBalancing LoadBalancing `yaml:"load_balancing" json:"load_balancing"`
	// HealthCheck, when set, checks every endpoint actively.
	HealthCheck *HealthCheck `yaml:"health_check" json:"health_check"`
	// Outlier, when set, ejects endpoints that keep failing requests.
	Outlier *Outlier `yaml:"outlier" json:"outlier"`
	// PanicThreshold, from 0 to 1, is the share of available endpoints below
	// which the balancer ignores health and ejection and uses them all. The
	// default, 0, never does: with no endpoint available, requests get 503.
	PanicThreshold float64 `yaml:"panic_threshold" json:"panic_threshold"`
	// MaxRequests caps the requests in flight to the cluster; more get 503.
	// Zero means no cap.
	MaxRequests int `yaml:"max_requests" json:"max_requests"`
	// RetryBudget bounds the retries of all routes to the cluster.
	RetryBudget RetryBudget `yaml:"retry_budget" json:"retry_budget"`
	Connection  Connection  `yaml:"connection" json:"connection"`
}

// Endpoint is one backend address.
type Endpoint struct {
	// Address is a host:port.
	Address string `yaml:"address" json:"address"`
	// Weight is the endpoint's relative share of traffic. Zero means 1.
	Weight uint32 `yaml:"weight" json:"weight"`
	Zone   string `yaml:"zone" json:"zone"`
}

// Discovery names the source of a cluster's endpoints.
type Discovery struct {
	// Discoverer is a key of Options.Discoverers.
	Discoverer string `yaml:"discoverer" json:"discoverer"`
	// Service is the service name passed to the discoverer.
	Service string `yaml:"service" json:"service"`
}

// Policy is a load-balancing policy.
type Policy string

// The load-balancing policies.
const (
	RoundRobin   Policy = "round_robin"   // weighted round robin, the default
	Random       Policy = "random"        // weighted random
	LeastRequest Policy = "least_request" // the less busy of two random endpoints
	PeakEWMA     Policy = "peak_ewma"     // the lower latency × load of two random endpoints
	RingHash     Policy = "ring_hash"     // consistent hashing on a request key
)

// LoadBalancing picks an endpoint for each request.
type LoadBalancing struct {
	Policy Policy `yaml:"policy" json:"policy"`
	// HashHeader, HashCookie and HashClientIP are the key of ring_hash. The
	// first that is set and present in a request is used; a request with
	// none goes to a random endpoint.
	HashHeader   string `yaml:"hash_header" json:"hash_header"`
	HashCookie   string `yaml:"hash_cookie" json:"hash_cookie"`
	HashClientIP bool   `yaml:"hash_client_ip" json:"hash_client_ip"`
}

// HealthCheckType is the protocol of an active health check.
type HealthCheckType string

// The health check types.
const (
	HTTPCheck HealthCheckType = "http" // GET Path, healthy on a 2xx status
	GRPCCheck HealthCheckType = "grpc" // grpc.health.v1.Health/Check, healthy when SERVING
)

// HealthCheck checks endpoints actively. A new endpoint counts as healthy
// until its first check, whose result applies at once.
type HealthCheck struct {
	// Type is "http", the default, or "grpc", which needs protocol h2 or h2c.
	Type HealthCheckType `yaml:"type" json:"type"`
	// Path of an HTTP check. The default is "/healthz".
	Path string `yaml:"path" json:"path"`
	// Service is the service name of a gRPC check; empty asks about the
	// server as a whole.
	Service string `yaml:"service" json:"service"`
	// Host is the Host header of the check. By default it is the endpoint's
	// address.
	Host string `yaml:"host" json:"host"`
	// Interval between checks of an endpoint. The default is 10s.
	Interval time.Duration `yaml:"interval" json:"interval"`
	// Timeout of one check. The default is 2s.
	Timeout time.Duration `yaml:"timeout" json:"timeout"`
	// UnhealthyThreshold is the failures in a row that mark an endpoint
	// unhealthy. The default is 3.
	UnhealthyThreshold int `yaml:"unhealthy_threshold" json:"unhealthy_threshold"`
	// HealthyThreshold is the successes in a row that mark it healthy again.
	// The default is 2.
	HealthyThreshold int `yaml:"healthy_threshold" json:"healthy_threshold"`
}

// Outlier configures passive outlier ejection; see
// [github.com/luminyra/resil.OutlierConfig], whose defaults apply to zero
// fields. Connection errors, resets, upstream timeouts, statuses of 500 and
// above except 501, and the gRPC codes UNKNOWN, INTERNAL, UNAVAILABLE and
// DATA_LOSS count as failures.
type Outlier struct {
	ConsecutiveFailures int           `yaml:"consecutive_failures" json:"consecutive_failures"`
	FailureRate         float64       `yaml:"failure_rate" json:"failure_rate"`
	MinRequests         int           `yaml:"min_requests" json:"min_requests"`
	Interval            time.Duration `yaml:"interval" json:"interval"`
	BaseEjection        time.Duration `yaml:"base_ejection" json:"base_ejection"`
	MaxEjection         time.Duration `yaml:"max_ejection" json:"max_ejection"`
	MaxEjectedFraction  float64       `yaml:"max_ejected_fraction" json:"max_ejected_fraction"`
}

// RetryBudget bounds retries to a share of requests; see
// [github.com/luminyra/resil.RetryBudgetConfig], whose defaults apply to zero
// fields. A MinPerSecond of -1 turns the floor off.
type RetryBudget struct {
	Ratio        float64       `yaml:"ratio" json:"ratio"`
	MinPerSecond float64       `yaml:"min_per_second" json:"min_per_second"`
	Window       time.Duration `yaml:"window" json:"window"`
}

// Connection tunes the connections to a cluster.
type Connection struct {
	// ConnectTimeout limits dialing and, separately, the TLS handshake. The
	// default is 5s.
	ConnectTimeout time.Duration `yaml:"connect_timeout" json:"connect_timeout"`
	// IdleTimeout closes pooled connections unused for this long. The
	// default is 90s. Keep it below the upstream's own keep-alive timeout.
	IdleTimeout time.Duration `yaml:"idle_timeout" json:"idle_timeout"`
	// MaxIdlePerEndpoint is the pooled idle HTTP/1.1 connections kept per
	// endpoint. The default is 1024.
	MaxIdlePerEndpoint int `yaml:"max_idle_per_endpoint" json:"max_idle_per_endpoint"`
	// MaxPerEndpoint caps the connections per endpoint; requests beyond it
	// wait. Zero means no cap.
	MaxPerEndpoint int `yaml:"max_per_endpoint" json:"max_per_endpoint"`
}

// clone returns a deep copy of r.
func (r Route) clone() Route {
	r.Match.Hosts = slices.Clone(r.Match.Hosts)
	r.Match.Methods = slices.Clone(r.Match.Methods)
	r.Match.Headers = slices.Clone(r.Match.Headers)
	r.Split = slices.Clone(r.Split)
	if r.SplitBy != nil {
		by := *r.SplitBy
		r.SplitBy = &by
	}
	r.RequestHeaders = r.RequestHeaders.clone()
	r.ResponseHeaders = r.ResponseHeaders.clone()
	if r.Retry != nil {
		p := *r.Retry
		p.Statuses = slices.Clone(p.Statuses)
		p.GRPCCodes = slices.Clone(p.GRPCCodes)
		r.Retry = &p
	}
	r.Plugins = maps.Clone(r.Plugins)
	return r
}

func (h HeaderRules) clone() HeaderRules {
	h.Set, h.Add, h.Remove = maps.Clone(h.Set), maps.Clone(h.Add), slices.Clone(h.Remove)
	return h
}

// clone returns a deep copy of c.
func (c Cluster) clone() Cluster {
	c.Endpoints = slices.Clone(c.Endpoints)
	if c.Discovery != nil {
		v := *c.Discovery
		c.Discovery = &v
	}
	if c.HealthCheck != nil {
		v := *c.HealthCheck
		c.HealthCheck = &v
	}
	if c.Outlier != nil {
		v := *c.Outlier
		c.Outlier = &v
	}
	return c
}
