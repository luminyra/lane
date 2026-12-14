<img align="right" src="https://images.luminyra.dev/luminyra/github/lane/logo.webp?v=1" alt="A brass railway switch with a teal lever and a coral knob." width="96" height="96">

# lane

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/lane.svg)](https://pkg.go.dev/github.com/luminyra/lane)
[![CI](https://github.com/luminyra/lane/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/lane/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/luminyra/lane)](https://goreportcard.com/report/github.com/luminyra/lane)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

lane is the layer 7 reverse-proxy core of an API gateway. It takes a table of routes and clusters and serves it as an `http.Handler`: it matches requests, balances them over healthy endpoints, retries and times them out, and passes native gRPC, streams and WebSocket through. The table can be replaced while requests are in flight.

- **Native gRPC.** Unary and bidirectional streaming over h2c or TLS, with trailers, `grpc-timeout`, gRPC health checks and errors as `grpc-status`. No gRPC or Protobuf dependency.
- **Routing.** Host (exact and `*.` wildcard), exact or segment-aware prefix paths with `{param}` segments, method and header matchers, weighted splits, path and host rewrites, header changes. Matching does not allocate.
- **Balancing.** Weighted round robin, random, least request, peak EWMA and consistent hashing, with static endpoints or any `disc.Discoverer`.
- **Resilience.** Active HTTP and gRPC health checks, outlier ejection, retries within a budget, per-route timeouts and per-cluster request limits.
- **Hot reload.** `Apply` swaps configurations atomically and keeps the pools, health and balancer state of clusters that did not change.
- **Only the standard library and other Luminyra libraries.**

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/lane/cover.webp?v=1" alt="A lever directs a single brass track onto one of two branches on a walnut base." width="640"></p>

## When to use it

Use lane to build a gateway or an edge proxy in Go whose behavior you extend with ordinary `net/http` middleware.

| | lane | `httputil.ReverseProxy` | Envoy, nginx, Traefik |
| --- | --- | --- | --- |
| Form | Go library | Go library | Separate server |
| Routing, balancing, health, retries | Built in | Yours to write | Built in |
| Native gRPC | Yes | Forwards it; errors are HTTP | Yes |
| Reload | `Apply` in process | Yours to write | Their own mechanisms |
| Extension | Go middleware per route | Go hooks | Filters and plugins |
| HTTP/3, gRPC-Web, gRPC transcoding, TCP proxying | No | No | Yes, to varying degrees |

If one upstream and no policy is all you need, `httputil.ReverseProxy` is enough. If you need HTTP/3, a large filter ecosystem or a proxy for services not written in Go with nothing to build, run Envoy or another server.

## Install

```sh
go get github.com/luminyra/lane
```

## Getting started

```go
package main

import (
	"log"
	"net/http"
	"time"

	"github.com/luminyra/lane"
)

func main() {
	proxy := lane.New(lane.Options{})
	defer proxy.Close()
	err := proxy.Apply(lane.Config{
		Clusters: []lane.Cluster{
			{
				Name:        "users",
				Protocol:    lane.H2C, // a plaintext gRPC server
				Endpoints:   []lane.Endpoint{{Address: "127.0.0.1:9090"}},
				HealthCheck: &lane.HealthCheck{Type: lane.GRPCCheck},
			},
			{Name: "web", Endpoints: []lane.Endpoint{{Address: "127.0.0.1:3000"}}},
		},
		Routes: []lane.Route{
			{Name: "users", Cluster: "users", Match: lane.Match{Prefix: "/users.v1.Users"}},
			{Name: "web", Cluster: "web", Timeout: 30 * time.Second},
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	// Accept HTTP/1.1 and, for gRPC clients without TLS, h2c.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{
		Addr:              ":8080",
		Handler:           proxy,
		Protocols:         protocols,
		ReadHeaderTimeout: 10 * time.Second,
		// No ReadTimeout or WriteTimeout: they would cut streams short.
		// Routes set their own limits.
	}
	log.Fatal(server.ListenAndServe())
}
```

## Common tasks

### Load the configuration from YAML

`Config` has `yaml` and `json` tags, and its `Validate` method reports every problem at once as a `*veto.Error` with paths such as `routes[2].match.prefix`, so [conf](https://github.com/luminyra/conf) can load it with the YAML package of your choice.

```yaml
clusters:
  - name: users
    protocol: h2c
    discovery: {discoverer: k8s, service: users}
    load_balancing: {policy: least_request}
    health_check: {type: grpc, interval: 5s}
    outlier: {consecutive_failures: 5}
routes:
  - name: users
    match: {hosts: [api.example.com], prefix: /users.v1.Users}
    cluster: users
    stream_timeout: 1h
    retry: {attempts: 3, per_try_timeout: 2s, allow_non_idempotent: true}
    plugins: {auth: jwt}
```

Reload by calling `Apply` again. An invalid configuration returns an error and leaves the current one in place.

### Discover endpoints

Register discoverers by name, and name them in clusters. A changed list takes effect without an `Apply`. `Apply` waits up to `Options.DiscoveryWait` for the first list of a new cluster, so that a reload has no moment without endpoints.

```go
proxy := lane.New(lane.Options{Discoverers: map[string]disc.Discoverer{
	"dns": disc.NewDNS(disc.DNSConfig{Host: func(s string) string { return s + ".internal" }}),
}})
```

### Attach middleware to routes

`Options.Wrap` wraps each route's handler at every `Apply`, and reads the settings it needs from `Route.Plugins`. Middleware from [trans](https://github.com/luminyra/trans), such as `trans.CORS` or `trans.LimitKeyed`, fits as it is. Keep state that must survive a reload, such as a rate limiter, outside the handler you return.

```go
Wrap: func(route lane.Route, next http.Handler) (http.Handler, error) {
	if route.Plugins["cors"] == true {
		next = trans.CORS(corsConfig)(next)
	}
	return next, nil
},
```

### Canary and split traffic

A route with more header matchers than another of the same pattern wins, so a header canary is one more route. A percentage canary is a split:

```yaml
split:
  - {cluster: users, weight: 95}
  - {cluster: users-canary, weight: 5}
```

Each request draws its share anew. `split_by` keeps the requests that share a value on one share, so a user does not move between versions; requests without the value are still drawn at random:

```yaml
split_by: {cookie: sid}   # or {header: x-user-id}, or {client_ip: true}
```

### Keep a client on one endpoint

```yaml
load_balancing: {policy: ring_hash, hash_header: x-user-id, hash_cookie: sid, hash_client_ip: true}
```

The first key present in the request is used. The ring depends only on endpoint addresses and weights, so gateway replicas agree, and losing an endpoint moves only its own keys.

### Connect with TLS

Protocol `h2`, or `tls: true`, connects with TLS against the system roots. For private roots or client certificates, give a `*tls.Config` by cluster name in `Options.TLS`. Endpoints found by address usually also need `server_name`.

### Send your own requests through a route

A route with `internal: true` and no `match` serves no client. `Proxy.ServeRoute(w, r, name)` sends a request of your own through it, such as the call a transcoder makes, with the route's balancing, retries, limits and observation.

### Forward what is not HTTP

`Proxy.Dial(ctx, cluster, key)` returns a connection to an endpoint of a cluster, chosen by its balancer and using its TLS. It tries another endpoint when one refuses, and counts towards `max_requests` until closed. Health checks speak HTTP or gRPC, so rely on outlier ejection for other protocols.

### Observe requests and endpoints

`Options.Observer` is called for every request, with the route, cluster, endpoint, status or gRPC code, error kind and retries, for your metrics and access logs. `Error` uses the names of the proxy metrics of [obs](https://github.com/luminyra/obs)/telemetry. `Proxy.Status` lists clusters and endpoints with health, ejection and requests in flight, for an administration API.

## How it works

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/lane/demo.webp?v=1"><img src="https://images.luminyra.dev/luminyra/github/lane/demo.webp?v=1" alt="lane matches the URL path, selects a cluster and forwards the request to a healthy endpoint." width="760"></a></p>

### Route precedence

1. Higher `priority` first (default 0).
2. An exact host, then wildcard hosts (longest first), then routes for any host.
3. Paths segment by segment: a literal beats `{param}`, which beats the end of a pattern. At the same end an exact path beats a prefix.
4. Routes that name methods, then routes with more header matchers, then the order in the configuration.

A host or path level that matches nothing falls back to the next: a request for `api.example.com/other` can still reach a route for any host. Prefixes match on segment boundaries, and a trailing slash in a prefix is ignored.

Requests whose decoded path has a `.` or `..` segment, or an empty one (`//`), get 400: an upstream might resolve it to a path that a route with other middleware guards.

### Reload

`Apply` builds a new snapshot and swaps one pointer. A request keeps the snapshot it started with, including its cluster's pools. A cluster equal to its predecessor is the same object. A changed one is rebuilt with new pools; it inherits health by address and, with an unchanged `discovery`, the current endpoint list. The goroutines of a replaced cluster stop, and its pooled connections close after its last request.

### Health

A new endpoint is healthy until checked, and its first check applies at once. Unhealthy and ejected endpoints are not picked. With none left the request gets 503 (`UNAVAILABLE`), unless `panic_threshold` is set and the available share is below it, in which case all endpoints are used.

### Retries

Without a `retry` section nothing is retried. With one:

- A request that never got a connection is retried whatever its method.
- Resets, `per_try_timeout`, the listed statuses (502, 503, 504) and gRPC codes (`UNAVAILABLE`) are retried for GET, HEAD, OPTIONS, TRACE, PUT and DELETE, or with `allow_non_idempotent`. Every gRPC call is a POST, so enable it on routes whose methods are safe to repeat.
- A gRPC code is retried only from a trailers-only response; nothing is retried after the response has started.
- The body is recorded as the upstream reads it, up to `buffer_bytes` (64 KiB), so streams are not held back. A longer body is forwarded and not retried.
- Each retry goes to another endpoint if there is one, and draws on the cluster's retry budget (by default 20% of requests plus 10 a second).

### Time limits

| Setting | Applies to |
| --- | --- |
| `timeout` | Plain HTTP exchanges, from arrival to the last byte |
| `stream_timeout` | gRPC calls, upgraded connections, SSE responses |
| `idle_timeout` | Any exchange with no body byte either way |
| `response_header_timeout` | Each attempt, until response headers |
| `retry.per_try_timeout` | The same, for routes that retry |
| `connection.connect_timeout` | Dialing and the TLS handshake (5s) |

All but the connect timeout are off by default. A `grpc-timeout` sent by the client is also enforced. A gRPC server may send its response headers only with its first message, so header timeouts suit unary methods. These limits end the upstream exchange; a client that reads too slowly is the server's to bound.

### Errors

Errors the proxy makes are `application/problem+json`, or for gRPC a trailers-only response with `grpc-status` and `grpc-message`:

| Failure | HTTP | gRPC |
| --- | --- | --- |
| No route | 404 | `UNIMPLEMENTED` |
| No configuration, no healthy endpoint, `max_requests` | 503 | `UNAVAILABLE` |
| Cannot connect, TLS, reset, invalid response | 502 | `UNAVAILABLE` |
| Time limit | 504 | `DEADLINE_EXCEEDED` |

Their messages are English. `Options.ErrorMessage` chooses another, such as by `Accept-Language`, from a reason such as `NO_ROUTE` or `UPSTREAM_TIMEOUT`; `ErrorMessages` lists the reasons with their English text. Status and code stay.

If the upstream fails after the response has started, a gRPC client gets the status in trailers, and any other client's connection or stream is aborted so that the response does not look complete.

### Forwarding

Hop-by-hop headers are removed. `X-Forwarded-For`, `-Proto` and `-Host` are replaced, or extended when the peer is in `Options.TrustedProxies`. The client's `Host` is kept unless rewritten. Compression is left to the two ends. Upgrades use HTTP/1.1 to the upstream even in an `h2` or `h2c` cluster, so its server must speak both; `h2c` upgrades are not forwarded.

### Limitations

- No HTTP/3, gRPC-Web, `CONNECT` or WebSocket over HTTP/2 (RFC 8441).
- A client that pauses an upload to an HTTP/1.1 upstream delays the report of that upstream's connection breaking until it sends again or a time limit passes, as with `net/http`'s transport generally. Set `idle_timeout` where this matters.

## Performance

A request through a proxy to an in-process upstream, compared with `httputil.ReverseProxy` using the same transport settings, pooled buffers and `X-Forwarded` headers. Apple M4, Go 1.27.3, median of 6 runs of `go test -bench=. -benchmem`. The numbers include the client, both servers and the upstream, so differences of a few percent are what there is to see.

| Request | lane | ReverseProxy |
| --- | ---: | ---: |
| HTTP/1.1, 1 KB, parallel | 12.4 µs, 140 allocs | 11.9 µs, 146 allocs |
| HTTP/1.1, 64 KB, parallel | 26.3 µs, 147 allocs | 25.4 µs, 157 allocs |
| h2c, 1 KB, parallel | 19.2 µs, 173 allocs | 18.8 µs, 179 allocs |
| gRPC unary over h2c, parallel | 32.7 µs, 269 allocs | 31.9 µs, 275 allocs |
| Handler only, serial | 29.5 µs, 76 allocs | 30.0 µs, 82 allocs |
| Handler only, with retry and timeout | 30.1 µs, 83 allocs | |
| Handler only, with an observer | 29.6 µs, 79 allocs | |

lane was 2–5% slower in the parallel runs and 2% faster in the serial one: routing and balancing cost little next to the two network hops, and lane does not beat the standard library's forwarding.

| Operation | ns/op | allocs/op |
| --- | ---: | ---: |
| Match among 17 routes | 47.6 | 0 |
| Pick, round robin | 2.5 | 0 |
| Pick, random | 16.9 | 0 |
| Pick, ring hash | 28.7 | 0 |
| Pick, least request | 36.7 | 0 |
| Pick, peak EWMA | 37.8 | 0 |

## API at a glance

| Name | Purpose |
| --- | --- |
| `New(Options)` | Creates a `Proxy` |
| `Proxy.Apply(Config)` | Validates and switches to a configuration |
| `Proxy.ServeHTTP` | Routes and proxies a request |
| `Proxy.Status` | Clusters and endpoints with their state |
| `Proxy.Close` | Stops background work and ends upgraded connections |
| `Options` | Discoverers, TLS, `Wrap`, `Observer`, trusted proxies, `ErrorMessage`, logger |
| `ErrorMessages` | The reasons and English messages of the proxy's own responses |
| `Config`, `Route`, `Cluster` | The routing table and upstreams; `Config.Validate` |
| `Match`, `HeaderMatch`, `WeightedCluster`, `Rewrite`, `HeaderRules` | Parts of a route |
| `RetryPolicy` | Retries of a route |
| `Endpoint`, `Discovery`, `LoadBalancing`, `HealthCheck`, `Outlier`, `RetryBudget`, `Connection` | Parts of a cluster |
| `Protocol`, `Policy`, `HealthCheckType` | `HTTP1`, `H2`, `H2C`; balancing policies; `HTTPCheck`, `GRPCCheck` |
| `Observer`, `Result`, `ErrorKind` | What happened to each request |
| `Status`, `ClusterStatus`, `EndpointStatus` | Introspection |
| `ErrClosed` | `Apply` after `Close` |

## Works with

- [resil](https://github.com/luminyra/resil) supplies outlier detection, peak EWMA and retry budgets.
- [disc](https://github.com/luminyra/disc) supplies endpoints, from DNS, Consul, Kubernetes or a static list.
- [trans](https://github.com/luminyra/trans) supplies the problem details and the middleware to wrap routes with.
- [veto](https://github.com/luminyra/veto) reports invalid configuration; [conc](https://github.com/luminyra/conc) pools the copy buffers.
- [conf](https://github.com/luminyra/conf) loads a `Config`, and [srv](https://github.com/luminyra/srv) runs the server.

## Versioning

lane follows semantic versioning. Before v1.0, a minor release may change the API; the [changelog](CHANGELOG.md) lists every change.

## Contributing

Run `make check` before sending a change, and `make bench` for changes on the request path.
