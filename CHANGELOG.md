# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
