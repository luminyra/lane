package lane

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptrace"
	"net/textproto"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const copyBufferSize = 32 << 10

// ServeHTTP routes a request and proxies it.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var rt *route
	var refuse *proxyError
	switch s := p.current.Load(); {
	case s == nil:
		refuse = errUnready
	case r.Method == http.MethodConnect:
		refuse = errConnect
	case unsafePath(r.URL.Path):
		refuse = errPath
	default:
		if rt = s.router.match(r); rt == nil {
			refuse = errNoRoute
		}
	}
	p.dispatch(w, r, rt, refuse)
}

// ServeRoute proxies a request through the internal route of that name,
// whatever its host and path. It is how a handler that makes requests of its
// own, such as a transcoder, reaches a cluster with the load balancing,
// retries and limits of a route. A name that no internal route has is answered
// like a request that matches nothing.
func (p *Proxy) ServeRoute(w http.ResponseWriter, r *http.Request, name string) {
	var rt *route
	var refuse *proxyError
	switch s := p.current.Load(); {
	case s == nil:
		refuse = errUnready
	case unsafePath(r.URL.Path):
		refuse = errPath
	default:
		if rt = s.internal[name]; rt == nil {
			refuse = errNoRoute
		}
	}
	p.dispatch(w, r, rt, refuse)
}

// dispatch serves a request with the route found for it, or refuses it.
func (p *Proxy) dispatch(w http.ResponseWriter, r *http.Request, rt *route, refuse *proxyError) {
	if p.opts.Observer != nil {
		p.observe(w, r, rt, refuse)
		return
	}
	// A request made while serving another one must not report into the
	// observation of that one.
	if observationOf(r.Context()) != nil {
		r = r.WithContext(context.WithValue(r.Context(), observationKey{}, (*observation)(nil)))
	}
	if refuse != nil {
		p.writeError(w, r, isGRPC(r.Header), refuse)
		return
	}
	rt.handler.ServeHTTP(w, r)
}

func (p *Proxy) observe(w http.ResponseWriter, r *http.Request, rt *route, refuse *proxyError) {
	start := time.Now()
	o := &observation{ResponseWriter: w, result: Result{GRPC: isGRPC(r.Header), GRPCStatus: -1}}
	if rt != nil {
		o.result.Route = rt.cfg.Name
	}
	if done := p.opts.Observer.Observe(r, o.result.Route); done != nil {
		defer func() {
			if o.result.Status == 0 {
				o.result.Status = http.StatusOK
			}
			o.result.Duration = time.Since(start)
			done(o.result)
		}()
	}
	if refuse != nil {
		o.result.Error = refuse.kind
		p.writeError(o, r, o.result.GRPC, refuse)
		return
	}
	rt.handler.ServeHTTP(o, r.WithContext(context.WithValue(r.Context(), observationKey{}, o)))
}

// exchange is one request being proxied.
type exchange struct {
	p     *Proxy
	rt    *route
	c     *cluster
	w     http.ResponseWriter
	rc    *http.ResponseController
	r     *http.Request
	obs   *observation // nil without an Observer
	start time.Time

	grpc    bool
	upgrade string

	// ctx covers every attempt. cancel is nil when nothing can end the
	// exchange before the client does.
	ctx           context.Context
	cancel        context.CancelCauseFunc
	cancelAttempt context.CancelCauseFunc // of the attempt in use
	timer, idle   *time.Timer
	body          *requestBody
	client        *clientWait
	// streaming is set for gRPC, upgrades and SSE. deadline is the client's
	// own limit, if limited. handler says that the time limit is the one of
	// a request that a handler made, on an internal route.
	streaming, limited bool
	handler            bool
	deadline           time.Duration
	heldUp             atomic.Bool // IdleTimeout passed while waiting for the client
	// unbind, for an upgrade, stops the client's departure from ending ctx.
	unbind func() bool

	trailer  http.Header // the names to announce upstream
	unjudged bool        // the response is not held against the endpoint

	trace   httptrace.ClientTrace
	gotConn atomic.Bool
	mu      sync.Mutex // guards w between RoundTrip and 1xx responses
	waiting bool       // RoundTrip is running
}

// attemptResult is the outcome of one attempt: a response or a failure.
type attemptResult struct {
	res *http.Response
	err *proxyError
	ep  *endpoint
}

// serve is the handler of a route, inside its middleware.
func (rt *route) serve(w http.ResponseWriter, r *http.Request) {
	x := &exchange{p: rt.p, client: new(clientWait), rt: rt, w: w, r: r, ctx: r.Context(), grpc: isGRPC(r.Header), obs: observationOf(r.Context())}
	if r.ProtoMajor == 1 && hasToken(r.Header["Connection"], "upgrade") {
		if up := r.Header.Get("Upgrade"); up != "" {
			// Forwarding h2c would let a client tunnel requests past the
			// routes, so it stays HTTP/1.1.
			switch {
			case !printable(up):
				x.fail(errUpgrade)
				return
			case !hasToken(r.Header["Upgrade"], "h2c"):
				x.upgrade = up
			}
		}
	}
	if !usable(r) {
		x.fail(errRequest)
		return
	}
	x.c = rt.pickCluster(r)
	if x.obs != nil {
		x.obs.result.Cluster = x.c.cfg.Name
	}
	if !x.c.acquire() {
		x.fail(errOverflow)
		return
	}
	defer x.c.release()
	x.rc = http.NewResponseController(w)
	defer x.end()
	x.start = time.Now()
	x.streaming = x.grpc || x.upgrade != ""
	if !rt.cfg.Internal {
		x.deadline, x.limited = ClientDeadline(r.Header)
	}
	x.limit()
	x.run()
}

func printable(s string) bool {
	for i := range len(s) {
		if s[i] < ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}

// limit arms the time limits of the whole exchange.
func (x *exchange) limit() {
	cfg := &x.rt.cfg
	limit := cfg.Timeout
	if x.streaming {
		limit = cfg.StreamTimeout
	}
	if x.grpc {
		if t, ok := grpcTimeout(x.r.Header.Get("Grpc-Timeout")); ok && (limit == 0 || t < limit) {
			limit, x.handler = t, x.rt.cfg.Internal
		}
	}
	if limit == 0 && cfg.StreamTimeout == 0 && cfg.IdleTimeout == 0 && x.upgrade == "" {
		return
	}
	parent := x.ctx
	if x.upgrade != "" {
		parent = context.WithoutCancel(parent)
	}
	ctx, cancel := context.WithCancelCause(parent)
	x.ctx, x.cancel = ctx, cancel
	if x.upgrade != "" {
		x.unbind = context.AfterFunc(x.r.Context(), func() { cancel(errCanceled) })
	}
	if limit > 0 {
		// Only Timeout says something about the endpoint. A stream may be quiet
		// until it ends, even without headers, so that takes a
		// ResponseHeaderTimeout.
		cause := func() *proxyError { return x.late(0, limit) }
		if x.streaming {
			cause = func() *proxyError { return errExpired }
		}
		x.timer = time.AfterFunc(limit, func() { cancel(cause()) })
	}
	if cfg.IdleTimeout > 0 {
		x.idle = time.AfterFunc(cfg.IdleTimeout, func() {
			if _, now := x.client.waited(); now {
				x.heldUp.Store(true)
			}
			cancel(errExpired)
		})
	}
}

// late explains why a time limit passed that began when the client had been
// waited for as long as before.
func (x *exchange) late(before, limit time.Duration) *proxyError {
	if x.client.heldUp(before, limit) {
		return errSlowBody
	}
	return errTimeout
}

// inconclusive tells an [Outcome] that the exchange says nothing about the
// upstream.
func (x *exchange) inconclusive() {
	if o, ok := x.r.Context().Value(outcomeKey{}).(*Outcome); ok {
		o.inconclusive.Store(true)
	}
}

// judge tells an [Outcome] if e, which ended the exchange, says nothing about
// the upstream. A client that left is told by its context.
func (x *exchange) judge(e *proxyError) {
	switch {
	case e.kind == BadRequest, e.kind == Overflow, e == errGaveUp,
		e == errExpired && (x.streaming && !x.handler || x.heldUp.Load()),
		x.overdue(e.kind):
		x.inconclusive()
	}
}

// overdue reports whether a failure of that kind may be the upstream breaking
// off at the deadline that the client set.
func (x *exchange) overdue(kind ErrorKind) bool {
	return kind == Reset && x.limited && time.Since(x.start) >= x.deadline
}

// expiring reports whether an upstream that says now that the deadline passed
// may mean the one that the client set. Much earlier it means a limit of its
// own. It may take off some of the time for the way.
func (x *exchange) expiring() bool {
	return x.limited && time.Since(x.start) >= x.deadline/2
}

// clientExpired reports whether an answer says that the deadline passed that
// the client set.
func (x *exchange) clientExpired(res *http.Response) bool {
	return x.expiring() && (res.StatusCode == http.StatusGatewayTimeout && !x.grpc || res.Header.Get("Grpc-Status") == deadlineExceeded)
}

// gaveUp reports whether an upstream may have answered with an error because
// the client did not go on with its body. A gRPC client need not.
func (x *exchange) gaveUp(res *http.Response, before, elapsed time.Duration) bool {
	return res.StatusCode >= 500 && !x.grpc && x.body != nil && !x.body.drained() && x.client.stalled(before, elapsed)
}

const deadlineExceeded = "4" // as a grpc-status

// grpcTimeout parses a grpc-timeout header, such as "200m".
func grpcTimeout(v string) (time.Duration, bool) {
	if len(v) < 2 || len(v) > 9 {
		return 0, false
	}
	var unit time.Duration
	switch v[len(v)-1] {
	case 'H':
		unit = time.Hour
	case 'M':
		unit = time.Minute
	case 'S':
		unit = time.Second
	case 'm':
		unit = time.Millisecond
	case 'u':
		unit = time.Microsecond
	case 'n':
		unit = time.Nanosecond
	default:
		return 0, false
	}
	var n time.Duration
	for i := range len(v) - 1 {
		if v[i] < '0' || v[i] > '9' {
			return 0, false
		}
		n = n*10 + time.Duration(v[i]-'0')
	}
	if n > time.Duration(1<<63-1)/unit {
		return 0, false
	}
	return max(n*unit, 1), true
}

func (x *exchange) touch() {
	if x.idle != nil {
		x.idle.Reset(x.rt.cfg.IdleTimeout)
	}
}

func (x *exchange) end() {
	if x.timer != nil {
		x.timer.Stop()
	}
	if x.idle != nil {
		x.idle.Stop()
	}
	if x.cancelAttempt != nil {
		x.cancelAttempt(nil)
	}
	if x.unbind != nil {
		x.unbind()
	}
	if x.cancel != nil {
		x.cancel(nil)
	}
	if x.body != nil {
		// Closing an unread HTTP/1.1 body waits for the client, which may
		// be waiting for this response.
		if x.r.ProtoMajor == 1 && !x.body.drained() {
			_ = x.rc.Flush()
		}
		x.body.finish()
	}
}

// fail answers a request that the upstream did not.
func (x *exchange) fail(e *proxyError) {
	if x.obs != nil {
		x.obs.result.Error = e.kind
	}
	x.judge(e)
	x.p.writeError(x.w, x.r, x.grpc, e)
}

func idempotent(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, http.MethodPut, http.MethodDelete:
		return true
	}
	return false
}

// hashKey returns the consistent hashing key of the request.
func (x *exchange) hashKey() (uint64, bool) {
	lb := &x.c.cfg.LoadBalancing
	if lb.Policy != RingHash {
		return 0, false
	}
	if x.c.hashHeader != "" {
		if v := x.r.Header[x.c.hashHeader]; len(v) > 0 && v[0] != "" {
			return hashString(v[0]), true
		}
	}
	if lb.HashCookie != "" {
		if v, ok := cookieValue(x.r.Header, lb.HashCookie); ok && v != "" {
			return hashString(v), true
		}
	}
	if lb.HashClientIP {
		return hashString(clientIP(x.r, x.p.opts.TrustedProxies)), true
	}
	return 0, false
}

// run picks endpoints and makes attempts until one is worth forwarding.
func (x *exchange) run() {
	r, rule := x.r, x.rt.retry
	attempts := 1
	repeatable := false
	if rule != nil && x.upgrade == "" {
		attempts = rule.attempts
		repeatable = rule.anyMethod || idempotent(r.Method)
		x.c.budget.Deposit()
	}
	if r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0 {
		record := 0
		if repeatable && attempts > 1 && r.ContentLength <= int64(rule.bufferSize) {
			record = rule.bufferSize
		}
		var touch func()
		if x.idle != nil {
			touch = x.touch
		}
		x.body = newRequestBody(r.Body, record, touch)
		x.body.client = x.client
		x.body.trailer = r.Trailer
		// The server writes the trailers to its request once the body ends,
		// which may be while another attempt begins. So look at them, and copy
		// the request, before the body is read.
		x.trailer = x.rt.requestOp.outboundTrailer(r.Trailer)
		x.r = r.WithContext(r.Context())
		x.body.interruptible = r.ProtoMajor >= 2
		// An HTTP/1.1 client cannot be interrupted, so it is read on the side
		// when something may need the transport to stop waiting for it.
		limited := x.cancel != nil || x.rt.cfg.ResponseHeaderTimeout > 0 || rule != nil && rule.perTry > 0
		x.body.async = r.ProtoMajor == 1 && (limited || x.c.cfg.Protocol == H2 || x.c.cfg.Protocol == H2C)
		if r.ProtoMajor == 1 {
			// Let the response start while the body is still being sent.
			_ = x.rc.EnableFullDuplex()
		}
	}
	header := x.p.outboundHeader(r, x.upgrade)
	x.rt.requestOp.disguised(header)
	x.rt.requestOp.apply(header)
	x.trace = httptrace.ClientTrace{
		GotConn:        func(httptrace.GotConnInfo) { x.gotConn.Store(true) },
		Got1xxResponse: x.informational,
	}

	key, hasKey := x.hashKey()
	var tried [maxAttempts]*endpoint
	ep := x.c.pick(key, hasKey, nil)
	if ep == nil {
		x.fail(errNoUpstream)
		return
	}
	var retries int
	var cause ErrorKind
	for {
		tried[retries] = ep
		if retries > 0 {
			header = header.Clone()
		}
		a := x.attempt(ep, header)
		if retries+1 < attempts && x.ctx.Err() == nil && x.retryable(a, repeatable) {
			// Find another endpoint before giving up this answer.
			if next := x.c.pick(key, hasKey, tried[:retries+1]); next != nil && x.c.budget.Withdraw() {
				cause = NoError
				if a.err != nil {
					cause = a.err.kind
				}
				x.discard(a)
				retries++
				ep = next
				if x.obs != nil {
					x.obs.result.Retries, x.obs.result.RetryCause = retries, cause
				}
				if !pause(x.ctx, rule.backoff, retries) {
					x.fail(x.ended())
					return
				}
				continue
			}
		}
		defer a.ep.inflight.Add(-1)
		if x.obs != nil {
			x.obs.result.Endpoint = a.ep.addr
		}
		if a.err != nil {
			x.fail(a.err)
			return
		}
		defer a.res.Body.Close()
		if x.body != nil {
			x.body.commit()
		}
		x.forward(a)
		return
	}
}

// ended explains why the exchange's context ended.
func (x *exchange) ended() *proxyError {
	if x.r.Context().Err() == nil {
		if e, ok := context.Cause(x.ctx).(*proxyError); ok {
			return e
		}
	}
	return errCanceled
}

func (x *exchange) discard(a attemptResult) {
	if a.res != nil {
		_ = a.res.Body.Close()
	}
	if x.cancelAttempt != nil {
		x.cancelAttempt(nil)
		x.cancelAttempt = nil
	}
	a.ep.inflight.Add(-1)
}

// retryable reports whether another attempt may replace a.
func (x *exchange) retryable(a attemptResult, repeatable bool) bool {
	if x.body != nil && !x.body.replayable() {
		return false
	}
	if a.err != nil {
		switch a.err.kind {
		case Connect, TLSError:
			return true // the upstream saw nothing
		case Timeout, Reset, ProtocolError:
			return repeatable
		}
		return false
	}
	if !repeatable {
		return false
	}
	rule := x.rt.retry
	if x.grpc {
		if status, ok := parseStatus(a.res.Header.Get("Grpc-Status")); ok {
			return status < 32 && rule.codes&(1<<status) != 0
		}
	}
	return slices.Contains(rule.statuses, a.res.StatusCode)
}

// attempt sends the request to ep once.
func (x *exchange) attempt(ep *endpoint, header http.Header) attemptResult {
	ep.inflight.Add(1)
	rt, r := x.rt, x.r

	ctx := x.ctx
	before, _ := x.client.waited()
	limit := rt.cfg.ResponseHeaderTimeout
	if rt.retry != nil && rt.retry.perTry > 0 && (limit == 0 || rt.retry.perTry < limit) {
		limit = rt.retry.perTry
	}
	var headerTimer *time.Timer
	if limit > 0 {
		var cancel context.CancelCauseFunc
		ctx, cancel = context.WithCancelCause(ctx)
		x.cancelAttempt = cancel
		headerTimer = time.AfterFunc(limit, func() { cancel(x.late(before, limit)) })
	}
	x.gotConn.Store(false)
	out := r.WithContext(httptrace.WithClientTrace(ctx, &x.trace))
	u := *r.URL
	rt.rewritePath(&u)
	u.Scheme, u.Host = x.c.scheme, ep.addr
	out.URL, out.Header, out.RequestURI, out.Close, out.TransferEncoding = &u, header, "", false, nil
	switch {
	case rt.cfg.Rewrite.Host != "":
		out.Host = rt.cfg.Rewrite.Host
	case rt.cfg.Rewrite.EndpointHost:
		out.Host = ""
	}
	out.Body, out.GetBody, out.Trailer = nil, nil, nil
	var release func() bool
	transport := x.c.transport
	if x.upgrade != "" {
		transport = x.c.upgrade
	}
	if x.body != nil {
		body := x.body
		out.Trailer = maps.Clone(x.trailer)
		sent := body.attempt(out.Trailer)
		out.Body = sent
		if x.cancel != nil || headerTimer != nil {
			// The HTTP/1.1 transport does not report a canceled request
			// until its read of the body returns.
			release = context.AfterFunc(ctx, func() { _ = sent.Close() })
		}
		if body.limit > 0 {
			// Lets the transport resend after a GOAWAY or a stale
			// connection.
			out.GetBody = func() (io.ReadCloser, error) {
				if !body.replayable() {
					return nil, errAbandoned
				}
				return body.attempt(out.Trailer), nil
			}
		}
	}

	sent := time.Now()
	x.setWaiting(true)
	res, err := transport.RoundTrip(out)
	x.setWaiting(false)
	if release != nil {
		release()
	}
	expired := headerTimer != nil && !headerTimer.Stop()
	if err == nil && (expired || x.ctx.Err() != nil) {
		_ = res.Body.Close()
		err = context.Cause(ctx)
		if err == nil {
			err = errTimeout
		}
	}
	elapsed := time.Since(sent)

	if err != nil {
		e := x.classify(ctx, err)
		if (e == errReset || e == errProtocol) && (x.client.stalled(before, elapsed) || oversized(out.URL, header)) {
			e = errGaveUp
		}
		switch {
		case e.kind == Canceled || e.kind == BadRequest || e == errExpired || e == errGaveUp || x.overdue(e.kind):
		default:
			x.c.record(ep, true)
			ep.observe(elapsed, true)
			x.p.logger.LogAttrs(r.Context(), slog.LevelDebug, "lane: upstream request failed",
				slog.String("route", rt.cfg.Name), slog.String("endpoint", ep.addr), slog.Any("error", err))
		}
		return attemptResult{err: e, ep: ep}
	}
	if x.clientExpired(res) || x.gaveUp(res, before, elapsed) {
		ep.observe(elapsed, false)
		x.unjudged = true
		return attemptResult{res: res, ep: ep}
	}
	x.unjudged = false
	failed := res.StatusCode >= 500 && res.StatusCode != http.StatusNotImplemented
	final := failed
	if x.grpc {
		if status, ok := parseStatus(res.Header.Get("Grpc-Status")); ok {
			failed, final = failed || grpcFailure(status), true
		}
	} else {
		final = true
	}
	ep.observe(elapsed, failed)
	if final {
		// A gRPC call with a message to come is judged by its trailers.
		x.c.record(ep, failed)
	}
	return attemptResult{res: res, ep: ep}
}

// grpcFailure reports whether a status points at the endpoint.
func grpcFailure(status int) bool {
	switch status {
	case 2, 13, 14, 15: // UNKNOWN, INTERNAL, UNAVAILABLE, DATA_LOSS
		return true
	}
	return false
}

func (x *exchange) classify(ctx context.Context, err error) *proxyError {
	if x.r.Context().Err() != nil {
		return errCanceled
	}
	if e, ok := context.Cause(ctx).(*proxyError); ok {
		return e
	}
	if x.body != nil {
		if src := x.body.sourceError(); src != nil {
			if _, ok := errors.AsType[*http.MaxBytesError](src); ok {
				return errTooLarge
			}
			return errBody
		}
	}
	return transportError(err, x.gotConn.Load())
}

// transportError explains err, which the transport returned without a
// response, by whether a connection was got. The http2 errors are not
// exported, so it matches their text.
func transportError(err error, gotConn bool) *proxyError {
	msg := err.Error()
	if !gotConn {
		_, verify := errors.AsType[*tls.CertificateVerificationError](err)
		_, header := errors.AsType[tls.RecordHeaderError](err)
		if verify || header || strings.Contains(msg, "tls: ") || strings.Contains(msg, "TLS handshake") {
			return errTLS
		}
		return errDial
	}
	if strings.Contains(msg, "request header list larger than") {
		return errHeaders
	}
	if strings.Contains(msg, "malformed") || strings.Contains(msg, "PROTOCOL_ERROR") {
		return errProtocol
	}
	return errReset
}

func (x *exchange) setWaiting(v bool) {
	x.mu.Lock()
	x.waiting = v
	x.mu.Unlock()
}

// informational forwards a 1xx response, such as 103 Early Hints. The server
// sends 100 Continue itself once the body is read.
func (x *exchange) informational(code int, header textproto.MIMEHeader) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.waiting || code == http.StatusContinue {
		return nil
	}
	h := x.w.Header()
	saved := h.Clone()
	maps.Copy(h, header)
	x.w.WriteHeader(code)
	clear(h)
	maps.Copy(h, saved)
	return nil
}

func addHeaders(dst, src http.Header) {
	for k, v := range src {
		if prior := dst[k]; prior != nil {
			v = append(prior, v...)
		}
		dst[k] = v
	}
}

// writeHeader starts a response to the client with the upstream's status and
// header, announcing its trailers. chunk drops the length, so that an
// HTTP/1.1 response is chunked and can carry them.
func writeHeader(w http.ResponseWriter, res *http.Response, chunk bool) {
	h := w.Header()
	addHeaders(h, res.Header)
	if _, ok := h["Content-Type"]; !ok {
		h["Content-Type"] = nil // don't let the server guess one
	}
	for k := range res.Trailer {
		h.Add("Trailer", k)
	}
	if chunk {
		h.Del("Content-Length")
	}
	w.WriteHeader(res.StatusCode)
}

// writeTrailer ends a response with the upstream's trailers, of which
// writeHeader announced the first announced.
func writeTrailer(w http.ResponseWriter, rc *http.ResponseController, res *http.Response, announced int) {
	if len(res.Trailer) == 0 {
		return
	}
	// Trailers need a chunked response, which a flush forces.
	_ = rc.Flush()
	h := w.Header() // relayWriter's header map changes when the response starts
	for k, v := range res.Trailer {
		if len(res.Trailer) != announced {
			k = http.TrailerPrefix + k
		}
		h[k] = v
	}
}

// forward writes the upstream's response to the client.
func (x *exchange) forward(a attemptResult) {
	res, w := a.res, x.w
	if res.StatusCode == http.StatusSwitchingProtocols {
		x.tunnel(a)
		return
	}
	if x.unjudged {
		x.inconclusive()
	}
	removeHopByHop(res.Header)
	x.rt.respOp.apply(res.Header)

	sse := isEventStream(res.Header)
	if sse && !x.grpc {
		x.becomeStream()
	}
	// The trailers-only form of a gRPC response ends with its headers.
	trailersOnly := x.grpc && res.Header.Get("Grpc-Status") != ""

	// The time that writes take is the client's.
	x.client.begin()
	announced := len(res.Trailer)
	// HTTP/1.1 carries trailers only after a chunked body, while an HTTP/2
	// upstream may announce both them and a length.
	chunk := announced > 0 && x.r.ProtoMajor == 1 && x.r.Method != http.MethodHead
	writeHeader(w, res, chunk)

	flush := !trailersOnly && (x.grpc || sse || chunk || res.ContentLength < 0)
	if flush {
		_ = x.rc.Flush()
	}
	x.client.end()
	buf := x.p.buffers.Get(copyBufferSize)
	defer x.p.buffers.Put(buf)
	for {
		n, rerr := res.Body.Read(*buf)
		if n > 0 {
			x.touch()
			x.client.begin()
			_, err := w.Write((*buf)[:n])
			if err == nil && flush {
				_ = x.rc.Flush()
			}
			x.client.end()
			if err != nil {
				if x.obs != nil {
					x.obs.result.Error = Canceled
				}
				return
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			x.broken(a.ep, rerr)
			return
		}
	}

	writeTrailer(w, x.rc, res, announced)
	if x.grpc {
		v := res.Trailer.Get("Grpc-Status")
		if status, ok := parseStatus(v); ok {
			if v == deadlineExceeded && x.expiring() {
				x.inconclusive()
			}
			if !trailersOnly && res.StatusCode < 500 {
				x.c.record(a.ep, grpcFailure(status))
			}
			if x.obs != nil {
				x.obs.status(v)
			}
		}
	}
}

// broken ends a response whose upstream failed part way. A gRPC client gets a
// status; any other sees the response cut short.
func (x *exchange) broken(ep *endpoint, err error) {
	e := errReset
	switch {
	case x.r.Context().Err() != nil:
		e = errCanceled
	case x.ctx.Err() != nil:
		e = x.ended()
	case x.client.stalled(0, time.Since(x.start)), x.client.paused():
		e = errGaveUp
	case !x.overdue(e.kind):
		x.c.record(ep, true)
	}
	x.judge(e)
	if e == errSlowBody {
		e = errExpired // the body may be the response's
	}
	if x.obs != nil {
		x.obs.result.Error = e.kind
	}
	x.p.logger.LogAttrs(x.r.Context(), slog.LevelDebug, "lane: upstream response failed",
		slog.String("route", x.rt.cfg.Name), slog.String("endpoint", ep.addr), slog.Any("error", err))
	if x.grpc {
		h := x.w.Header()
		h.Set(http.TrailerPrefix+"Grpc-Status", strconv.Itoa(int(e.code)))
		h.Set(http.TrailerPrefix+"Grpc-Message", grpcMessage(x.p.errorMessage(x.r, e)))
		if x.obs != nil {
			x.obs.result.GRPCStatus = int(e.code)
		}
		return
	}
	if x.r.Context().Value(http.ServerContextKey) != nil {
		panic(http.ErrAbortHandler)
	}
}

func isEventStream(h http.Header) bool {
	v := h["Content-Type"]
	if len(v) == 0 {
		return false
	}
	media, _, _ := strings.Cut(v[0], ";")
	return strings.EqualFold(strings.TrimSpace(media), "text/event-stream")
}

// becomeStream swaps Timeout for StreamTimeout once the response turns out to
// be a stream.
func (x *exchange) becomeStream() {
	x.streaming = true
	if x.cancel == nil {
		return
	}
	if x.timer != nil {
		x.timer.Stop()
		x.timer = nil
	}
	if d := x.rt.cfg.StreamTimeout; d > 0 {
		cancel := x.cancel
		x.timer = time.AfterFunc(d-time.Since(x.start), func() { cancel(errExpired) })
	}
}
