// Package lane is a layer 7 reverse proxy for gateways: routing, load
// balancing, health checking and resilience for HTTP/1.1, HTTP/2 and native
// gRPC upstreams, using only the standard library and other Luminyra
// libraries.
//
// # Proxy
//
// A [Proxy] is an http.Handler. It is created with [New], and [Proxy.Apply]
// gives it a [Config] of routes and clusters, at start and again on every
// reload. Apply validates and builds the configuration off the request path
// and switches to it atomically: requests in flight finish on the one they
// started with, and clusters that did not change keep their connections,
// health and balancer state.
//
//	proxy := lane.New(lane.Options{})
//	defer proxy.Close()
//	err := proxy.Apply(lane.Config{
//		Clusters: []lane.Cluster{{Name: "users", Protocol: lane.H2C,
//			Endpoints: []lane.Endpoint{{Address: "10.0.0.7:9090"}}}},
//		Routes: []lane.Route{{Name: "users", Cluster: "users",
//			Match: lane.Match{Prefix: "/users.v1.Users"}}},
//	})
//
// # Routing
//
// Routes match on host, path, method and headers. Routes of higher
// [Route.Priority] are tried first; then exact hosts before wildcards before
// any host; then paths segment by segment, a literal before a "{param}"
// before the end of a pattern, and an exact path before a prefix; then routes
// that name methods; then those with more header matchers; then the order of
// the configuration. Matching does not allocate.
//
// # Upstreams
//
// Each cluster has its own connection pools, speaks HTTP/1.1, HTTP/2 over TLS
// or HTTP/2 without TLS, and takes its endpoints from the configuration or a
// github.com/luminyra/disc Discoverer. It balances by round robin, random,
// least request, peak EWMA or consistent hashing, checks endpoints actively
// over HTTP or the gRPC health protocol, ejects the ones that fail, caps
// requests in flight and retries within a budget.
//
// # Forwarding without routes
//
// A [Forwarder] makes the attempts of one request to upstreams that its
// caller chooses one by one through a [Plan]: Next builds each attempt's
// request, Judge decides whether to accept, retry or reject what came back,
// and Relay writes the accepted response, transformed if need be. Nothing is
// written to the client before Relay's first byte, so failover is possible
// until then and never after; a call that finds no answer returns
// [ErrUnanswered] and leaves the answer to the caller.
//
// # Streams
//
// gRPC calls, including bidirectional streams, pass through with their
// trailers; so do Server-Sent Events, WebSocket and other upgrades, request
// and response trailers and 1xx responses. Route.Timeout does not apply to
// them; [Route.StreamTimeout] does.
package lane
