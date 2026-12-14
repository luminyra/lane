package lane

import (
	"encoding/json/v2"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/luminyra/veto"
)

func fields(t *testing.T, err error) []string {
	t.Helper()
	e, ok := errors.AsType[*veto.Error](err)
	if !ok {
		t.Fatalf("not a veto error: %v", err)
	}
	var out []string
	for _, v := range e.Violations {
		out = append(out, v.Field+" "+v.Reason)
	}
	return out
}

func TestValidate(t *testing.T) {
	cfg := Config{
		Clusters: []Cluster{
			{Protocol: "spdy", Discovery: &Discovery{}, Endpoints: []Endpoint{{Address: "x"}, {Address: "a:1"}, {Address: "a:1"}}},
			{Name: "a", Protocol: H2C, TLS: true, PanicThreshold: 2, MaxRequests: -1,
				LoadBalancing: LoadBalancing{Policy: RingHash},
				HealthCheck:   &HealthCheck{Type: "tcp", Interval: -1, Timeout: -1, UnhealthyThreshold: -1, HealthyThreshold: -1},
				Outlier:       &Outlier{FailureRate: 2},
				RetryBudget:   RetryBudget{Ratio: -1},
				Connection:    Connection{ConnectTimeout: -1, IdleTimeout: -1, MaxIdlePerEndpoint: -1, MaxPerEndpoint: -1}},
			{Name: "a", Endpoints: []Endpoint{{Address: "h:0"}}, HealthCheck: &HealthCheck{Type: GRPCCheck},
				LoadBalancing: LoadBalancing{Policy: "x", HashHeader: "a b", HashCookie: "a b"}},
			{Name: "b", HealthCheck: &HealthCheck{Path: "x"}},
		},
		Routes: []Route{
			{Match: Match{Hosts: []string{"a:80", "*", "a*.com"}, Path: "x", Prefix: "/{a/b}", Methods: []string{"get"},
				Headers: []HeaderMatch{{Name: "a b", Value: "1", Prefix: "2"}}}},
			{Name: "r", Cluster: "zz", Split: []WeightedCluster{{Cluster: "a"}},
				Match:           Match{Path: "/a?b", Prefix: ""},
				Rewrite:         Rewrite{Prefix: "x", Host: "a/b", EndpointHost: true},
				RequestHeaders:  HeaderRules{Set: map[string]string{"Host": "x"}, Remove: []string{"a b"}},
				ResponseHeaders: HeaderRules{Add: map[string]string{"X-A": "a\nb"}},
				Timeout:         -1, StreamTimeout: -1, IdleTimeout: -1, ResponseHeaderTimeout: -1,
				Retry: &RetryPolicy{Attempts: 9, PerTryTimeout: -1, Backoff: -1, BufferBytes: -1,
					Statuses: []int{200}, GRPCCodes: []string{"OK", "nope"}}},
			{Name: "r", Cluster: "zz", Match: Match{Prefix: "/a/../b"}},
			{Name: "s", Split: []WeightedCluster{{Cluster: "zz"}}},
		},
	}
	got := fields(t, cfg.Validate())
	want := []string{
		"clusters[0].name REQUIRED", "clusters[0].protocol ONE_OF", "clusters[0].discovery CONFLICT",
		"clusters[0].discovery.discoverer REQUIRED", "clusters[0].discovery.service REQUIRED",
		"clusters[0].endpoints[0].address INVALID_FORMAT", "clusters[0].endpoints[2].address DUPLICATE",
		"clusters[1].tls CONFLICT", "clusters[1].endpoints REQUIRED", "clusters[1].load_balancing REQUIRED",
		"clusters[1].health_check.type ONE_OF", "clusters[1].health_check.interval TOO_SMALL",
		"clusters[1].health_check.timeout TOO_SMALL", "clusters[1].health_check.unhealthy_threshold TOO_SMALL",
		"clusters[1].health_check.healthy_threshold TOO_SMALL", "clusters[1].outlier INVALID_VALUE",
		"clusters[1].panic_threshold OUT_OF_RANGE", "clusters[1].max_requests TOO_SMALL",
		"clusters[1].retry_budget INVALID_VALUE", "clusters[1].connection.connect_timeout TOO_SMALL",
		"clusters[2].name DUPLICATE", "clusters[2].endpoints[0].address INVALID_FORMAT",
		"clusters[2].load_balancing.policy ONE_OF", "clusters[2].health_check.type CONFLICT",
		"clusters[3].health_check.path INVALID_FORMAT",
		"routes[0].name REQUIRED", "routes[0].match.hosts[0] INVALID_FORMAT", "routes[0].match.hosts[1] INVALID_FORMAT",
		"routes[0].match.prefix CONFLICT", "routes[0].match.path INVALID_FORMAT", "routes[0].match.prefix INVALID_FORMAT",
		"routes[0].match.methods[0] INVALID_FORMAT", "routes[0].match.headers[0].name INVALID_FORMAT",
		"routes[0].cluster REQUIRED",
		"routes[1].match.path INVALID_FORMAT", "routes[1].split CONFLICT", "routes[1].split OUT_OF_RANGE",
		"routes[1].rewrite.prefix INVALID_FORMAT", "routes[1].rewrite.host INVALID_FORMAT",
		"routes[1].rewrite.endpoint_host CONFLICT", "routes[1].request_headers.set.Host RESERVED",
		"routes[1].response_headers.add.X-A INVALID_FORMAT", "routes[1].timeout TOO_SMALL",
		"routes[1].retry.attempts OUT_OF_RANGE", "routes[1].retry.buffer_bytes OUT_OF_RANGE",
		"routes[1].retry.statuses[0] OUT_OF_RANGE", "routes[1].retry.grpc_codes[1] UNKNOWN",
		"routes[2].name DUPLICATE", "routes[2].cluster UNKNOWN", "routes[2].match.prefix INVALID_FORMAT",
		"routes[3].split[0].cluster UNKNOWN",
	}
	for _, w := range want {
		if !slices.Contains(got, w) {
			t.Errorf("missing %q", w)
		}
	}
	if t.Failed() {
		t.Log(strings.Join(got, "\n"))
	}
	if err := (Config{}).Validate(); err != nil {
		t.Error(err)
	}
	many := Config{Routes: make([]Route, 200)}
	if e, _ := errors.AsType[*veto.Error](many.Validate()); e == nil || len(e.Violations) != 100 || e.Omitted == 0 {
		t.Error("violations are not capped")
	}
}

func TestConfigDecodes(t *testing.T) {
	var cfg Config
	err := json.Unmarshal([]byte(`{"clusters":[{"name":"a","protocol":"h2c","endpoints":[{"address":"a:1","weight":2}],
		"health_check":{"type":"grpc"},"max_requests":10}],
		"routes":[{"name":"r","cluster":"a","match":{"prefix":"/a","headers":[{"name":"x","value":"1"}]},
		"plugins":{"auth":"jwt"}}]}`), &cfg, json.RejectUnknownMembers(true))
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.Routes[0].Plugins["auth"] != "jwt" || cfg.Clusters[0].Endpoints[0].Weight != 2 {
		t.Errorf("%+v", cfg)
	}
}

func TestApplyErrors(t *testing.T) {
	p := New(Options{Wrap: func(r Route, next http.Handler) (http.Handler, error) {
		if r.Name == "bad" {
			return nil, errors.New("no such plugin")
		}
		return nil, nil
	}})
	if err := p.Apply(Config{Routes: []Route{{}}}); err == nil {
		t.Error("invalid config applied")
	}
	c := cluster1("a", HTTP1, "a:1")
	c.Endpoints, c.Discovery = nil, &Discovery{Discoverer: "none", Service: "s"}
	if got := fields(t, p.Apply(simple(c))); !slices.Contains(got, "clusters[0].discovery.discoverer UNKNOWN") {
		t.Error(got)
	}
	cfg := simple(cluster1("a", HTTP1, "a:1"))
	cfg.Routes[0].Name = "bad"
	if err := p.Apply(cfg); err == nil || !strings.Contains(err.Error(), `route "bad": no such plugin`) {
		t.Error(err)
	}
	cfg.Routes[0].Name = "good"
	if err := p.Apply(cfg); err != nil {
		t.Error(err)
	}
	p.Close()
	p.Close()
	if err := p.Apply(cfg); !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
}
