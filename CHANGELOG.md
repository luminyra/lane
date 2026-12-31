# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.8.1] - 2027-01-01

Released as `v0.8.1`.

### Changed

- A request whose method, host or announced trailer name is invalid is answered with 400 `INVALID_REQUEST`, and one whose headers are larger than an HTTP/2 upstream accepts with 431 `HEADERS_TOO_LARGE`, instead of 502. Both are reported as `BadRequest`. Add the reasons to the translations of `Options.ErrorMessage`.
- Request trailers that HTTP forbids, such as `Authorization`, are not passed on, and neither are those with the name of a forwarding header or of one that the route's `request_headers` sets or removes.

### Fixed

- An upstream that answers with 504 or `DEADLINE_EXCEEDED` in less than half of the time that the client allowed counts as a failure again in outlier detection and for `WithOutcome`. To notice a gRPC upstream that hangs, set `response_header_timeout`: `stream_timeout` alone also ends streams that are only quiet.

### Security

- A request with trailers on a route with `retry` could crash the process when an attempt failed while the body was still arriving.
- Requests that the transport or an HTTP/2 upstream refuses for what the client sent no longer count as failures of the endpoint, nor does an upstream that breaks off, or answers with an error, after waiting for the client to send the body or to take the response.

## [0.8.0] - 2026-12-31

Released as `v0.8.0`.

### Added

- `WithOutcome` tells the middleware of a route whether the way a request ended says anything about the upstream, so that a circuit breaker can leave out what the client caused. `ClientDeadline` returns the time limit that a client set with `Grpc-Timeout` or `Connect-Timeout-Ms`.

### Changed

- A `timeout`, `response_header_timeout` or `per_try_timeout` that a slow request body used up is answered with 408 `SLOW_BODY` instead of 504 `UPSTREAM_TIMEOUT`, is not retried and is reported as `BadRequest`. Add the reason to the translations of `Options.ErrorMessage`.

### Security

- Clients that send their request body slowly, or that set a short deadline of their own, no longer count as failures of the endpoint in outlier detection and `peak_ewma`.
- A client's header that has `_` for `-` in the name of a forwarding header, or of one that the route's `request_headers` sets or removes, is dropped like the header itself.

## [0.7.3] - 2026-12-29

Released as `v0.7.3`.

### Dependencies

- [`lane`](https://github.com/luminyra/lane/compare/v0.7.2...v0.7.3) updates its Go module dependencies, including `conc v0.6.0`, `disc v0.6.0`, `resil v0.8.1`, `trans v0.8.1`.

## [0.7.2] - 2026-12-23

Released as `v0.7.2`.

### Changed

- The proxy and `Forwarder` share their retry wait and the code that writes response headers and trailers. No behavior change.

## [0.7.1] - 2026-12-20

Released as `v0.7.1`.

### Fixed

- A backslash counts as a path separator when lane refuses dot and empty segments, so a decoded path such as `/api/..\admin` gets 400 `INVALID_PATH` instead of reaching an upstream that treats `\` as `/` and resolves it past the route's middleware.
- The `Options.TrustedProxies` documentation describes what lane does: from trusted peers the forwarding headers pass through and only `X-Forwarded-For` is extended.

### Changed

- `Forwarder` recognizes its own errors wrapped in others, and shares the transport error classification with the proxy; `cmp.Or` and `strings.CutLast` replace local helpers.

## [0.7.0] - 2026-12-18

Released as `v0.7.0`.

### Changed

- `RetryAfter` uses `resil.ParseRetryAfter` from resil v0.7.0. Delay-seconds must be plain digits, so `+5` is now invalid, and a delay too long to represent is the longest `time.Duration` instead of invalid.

## [0.6.1] - 2026-12-18

Released as `v0.6.1`.

### Fixed

- From peers outside `Options.TrustedProxies`, every `X-Forwarded-*` header, `True-Client-Ip` and `Cf-Connecting-Ip` is removed along with `Forwarded` and `X-Real-Ip`, so clients can no longer spoof headers such as `X-Forwarded-Prefix` or `X-Forwarded-Port`.
- A route `backoff` too large to multiply no longer overflows and panics on retry; the wait saturates as `Forwarder.Backoff` already did.

## [0.6.0] - 2026-12-16

Released as `v0.6.0`.

### Changed

- `Config` carries `toml` tags instead of `yaml` tags, and validation errors name settings by their TOML keys. The README examples use TOML. Requires disc v0.4.0.

## [0.5.0] - 2026-12-15

Released as `v0.5.0`.

### Added

- `WithCluster(ctx, name)`: middleware attached by `Options.Wrap` can send a request to a cluster of its choice instead of the route's cluster or split, such as a canary for callers it has authenticated. The route's rewrites, header rules, timeouts and retries still apply; the choice also holds for internal routes reached with `ServeRoute` and that context, and an unknown name is ignored.

## [0.4.0] - 2026-12-15

Released as `v0.4.0`.

- Add Proxy.ApplyWithTLS for atomic route and cluster credential reloads.

- Bound error prefix reads and retry delays and snapshot proxy option maps.

## [0.3.0] - 2026-12-15

Released as `v0.3.0`.

### Added

- `Forwarder`, which makes the attempts of a request to upstreams that its
  caller chooses one by one through a `Plan` (`Next`, `Judge`, `Relay`,
  `Done`), outside the routes and clusters of a `Proxy`. It classifies each
  failure, holds the response back until its first byte so that a stream
  that breaks before then fails over, and returns `ErrUnanswered` without
  writing anything when no attempt is accepted. It has attempt, retry
  budget, backoff, response header and idle limits.
- `Attempt` and `Verdict` (`Accept`, `Retry`, `Reject`); `DefaultJudge`, the
  judgment routes use; `CopyResponse`, the default relay; `RetryAfter`, which
  reads a `Retry-After` header.

## [0.2.0] - 2026-12-14

Released as `v0.2.0`.

### Added

- `Route.Internal` and `Proxy.ServeRoute`: routes that match no request and are
  reached by name, for handlers that make requests of their own.
- `Proxy.Dial` connects to an endpoint of a cluster for traffic that is not
  HTTP.
- `Route.SplitBy`: a header, cookie or the client address keeps a request on
  the same share of a split.

## [0.1.0] - 2026-12-14

Released as `v0.1.0`.

### Added

- `Proxy`, a layer 7 reverse proxy that is an `http.Handler`, with atomic,
  validated reload through `Apply`, per-route middleware through
  `Options.Wrap`, `Observer`, `Status` and `Close`.
- Routing by host, exact and prefix paths with parameters, method and headers,
  with weighted splits, path and host rewrites and header rules.
- HTTP/1.1, h2 and h2c upstreams; native gRPC including bidirectional
  streaming; trailers, Server-Sent Events, WebSocket and other upgrades, 1xx.
- Weighted round robin, random, least request, peak EWMA and ring hash
  balancing over static or discovered endpoints.
- Active HTTP and gRPC health checks, outlier ejection, panic threshold,
  retries with replayed bodies and a retry budget, time limits and a
  per-cluster request limit.
- `Options.ErrorMessage` chooses what the client is told about the responses the proxy makes itself, such as in its language; `ErrorMessages` lists their reasons.
