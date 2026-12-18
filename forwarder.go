package lane

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/resil"
)

// ErrUnanswered is returned by [Forwarder.Forward] when no attempt was
// accepted: the plan had no upstream left, the attempts or the retry budget
// ran out, or the last verdict was [Reject]. Nothing was written to the
// client, so the caller answers, using the last attempt to say why.
var ErrUnanswered = errors.New("lane: no upstream answered")

const (
	defaultForwardAttempts = 3
	defaultErrorBody       = 64 << 10
)

// Forwarder sends a request to upstreams that its caller chooses attempt by
// attempt, outside the routes and clusters of a [Proxy]: the caller decides
// where each attempt goes and what it sends, lane times it, classifies its
// failure, and fails over to the next attempt for as long as nothing has been
// written to the client. It suits gateways whose upstream choice is their own
// business, such as one that picks a provider and a credential for each
// request.
//
// The zero value is ready to use. A Forwarder is safe for concurrent use and
// must not be copied after first use.
type Forwarder struct {
	// Transport sends the attempts that name none. The default speaks
	// HTTP/1.1 and HTTP/2 over TLS, honors the proxy environment variables,
	// connects within 5s and leaves compression to the two ends.
	Transport http.RoundTripper
	// Attempts bounds the attempts of one Forward call. The default is 3.
	Attempts int
	// Budget, when set, limits retries across calls: every call deposits,
	// and every attempt after the first withdraws.
	Budget *resil.RetryBudget
	// Backoff, when set, is the base of a jittered exponential wait before
	// each retry, up to ten times it. Zero retries at once, which suits
	// a retry that goes to another upstream.
	Backoff time.Duration
	// HeaderTimeout bounds each attempt until its response headers arrive.
	HeaderTimeout time.Duration
	// IdleTimeout ends a response whose body sends nothing for this long,
	// such as a stalled stream.
	IdleTimeout time.Duration
	// ErrorBodyBytes is how much of the body of a response with status 400
	// or above is read into [Attempt.ErrorBody] before the plan judges it.
	// Without IdleTimeout the prefix read is bounded by HeaderTimeout
	// or ten seconds when neither timeout is set.
	// The default is 64 KiB; a negative value reads none.
	ErrorBodyBytes int
}

// Plan is how one [Forwarder.Forward] call chooses and judges its attempts.
// Its functions are called one at a time, on the goroutine of the call, so
// they may share the caller's variables without locking.
type Plan struct {
	// Next prepares attempt n, counted from 1: it chooses an upstream and
	// returns the request to send there. It returns nil when no upstream is
	// left, and an error to end the call with that error. An upstream that
	// cannot take the request, such as one whose credential fails, is
	// skipped inside Next by choosing another. Next is required.
	Next func(ctx context.Context, n int) (*Attempt, error)
	// Judge decides what an attempt means: its response, before any of it
	// reaches the client, or its failure. It is called again when Relay
	// fails before writing anything. The default is [DefaultJudge].
	Judge func(a *Attempt) Verdict
	// Relay writes an accepted response to the client. It may transform
	// it, such as translating its body or each event of a stream. Nothing
	// reaches the client before Relay writes its first byte: a status or
	// header set before then is held back, so that when Relay fails before
	// that byte the attempt is judged again and another may replace it.
	// The default is [CopyResponse].
	Relay func(w http.ResponseWriter, a *Attempt) error
	// Done, when set, is told of every attempt when it ends, for metrics,
	// traces and the health of the upstream.
	Done func(a *Attempt)
}

// Attempt is one try of a [Forwarder.Forward] call. Next fills in where it
// goes; the Forwarder fills in what happened.
type Attempt struct {
	// Request is what is sent. Its URL is absolute. Its context is the
	// parent of the attempt's, which the client's departure and the time
	// limits also end. Give each attempt a body of its own.
	Request *http.Request
	// Transport sends Request. When nil, the Forwarder's is used.
	Transport http.RoundTripper
	// Target is the caller's, such as the provider and credential the
	// attempt goes to. lane does not read it.
	Target any

	// N counts the attempts of the call, from 1.
	N int
	// Response is the upstream's response, or nil when there is none. Its
	// body is closed when the attempt ends.
	Response *http.Response
	// ErrorBody holds the start of the body of a response with status 400 or
	// above, up to Forwarder.ErrorBodyBytes. Response.Body still reads all
	// of it.
	ErrorBody []byte
	// Err is why the attempt failed: no response, a response that could
	// not be read, or Relay's error.
	Err error
	// Kind classifies Err: Connect and TLSError for a request the upstream
	// never saw, Timeout, Reset, ProtocolError for a response or a relay
	// that broke, Canceled when the client left. It is NoError without Err.
	Kind ErrorKind
	// Verdict is the plan's judgment of the attempt.
	Verdict Verdict
	// Sent is when the request was sent, Responded when its response
	// headers arrived, FirstByte when the response started to reach the
	// client, with its first byte or, for an empty body, its status, and
	// Ended when the attempt ended. Times that did not happen are zero.
	Sent, Responded, FirstByte, Ended time.Time

	readErr atomic.Pointer[error] // the first error reading Response.Body
}

// Unsent reports whether the upstream cannot have seen the request: no
// connection or no TLS session was made. Such a request is safe to send
// elsewhere whatever its method.
func (a *Attempt) Unsent() bool { return a.Kind == Connect || a.Kind == TLSError }

// Written reports whether any of the response reached the client, after
// which no other attempt can replace it.
func (a *Attempt) Written() bool { return !a.FirstByte.IsZero() }

// Verdict is a plan's judgment of an attempt.
type Verdict uint8

// The verdicts. The zero Verdict is an attempt not judged yet.
const (
	// Accept relays the response to the client. An attempt without a
	// response cannot be accepted and counts as rejected.
	Accept Verdict = iota + 1
	// Retry discards the attempt and makes another, if the attempts and
	// the retry budget allow and Next has one.
	Retry
	// Reject discards the attempt and ends the call unanswered.
	Reject
)

var verdictNames = [...]string{"", "accept", "retry", "reject"}

// String returns "accept", "retry", "reject", or "" for the zero Verdict.
func (v Verdict) String() string {
	if int(v) < len(verdictNames) {
		return verdictNames[v]
	}
	return "verdict(" + strconv.Itoa(int(v)) + ")"
}

// DefaultJudge is the judgment of a [Plan] without its own, the one routes
// use. It retries a request the upstream never saw, and, for GET, HEAD,
// OPTIONS, TRACE, PUT and DELETE, a timeout, a broken connection or
// response, and the statuses 502, 503 and 504. It accepts any other
// response, and rejects other failures.
func DefaultJudge(a *Attempt) Verdict {
	if a.Err != nil {
		switch {
		case a.Kind == Canceled:
			return Reject
		case a.Unsent():
			return Retry
		case idempotent(a.Request.Method) && (a.Kind == Timeout || a.Kind == Reset || a.Kind == ProtocolError):
			return Retry
		}
		return Reject
	}
	switch a.Response.StatusCode {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		if idempotent(a.Request.Method) {
			return Retry
		}
	}
	return Accept
}

// defaultForwardTransport is the Transport of a Forwarder without one.
var defaultForwardTransport = sync.OnceValue(func() *http.Transport {
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetHTTP2(true)
	t := newTransport(Connection{}, p, &tls.Config{MinVersion: tls.VersionTLS12})
	t.Proxy = http.ProxyFromEnvironment
	return t
})

// Forward makes the attempts of plan until one is accepted and relayed to w,
// and returns the last attempt, or nil when Next offered none. The error is
// nil when the accepted response was relayed whole, and Relay's error when
// it broke off after its first byte; the client has an answer either way.
// Otherwise nothing was written to w and the error is [ErrUnanswered], the
// error of Next, or the cause of the client's context when the client left.
//
// An attempt is never retried after its first byte reaches the client. 1xx
// responses and protocol upgrades are not forwarded.
func (f *Forwarder) Forward(w http.ResponseWriter, r *http.Request, plan Plan) (*Attempt, error) {
	if plan.Next == nil {
		return nil, errors.New("lane: Plan.Next is nil")
	}
	judge := plan.Judge
	if judge == nil {
		judge = DefaultJudge
	}
	relay := plan.Relay
	if relay == nil {
		relay = CopyResponse
	}
	ctx := r.Context()
	if f.Budget != nil {
		f.Budget.Deposit()
	}
	attempts := orDefault(f.Attempts, defaultForwardAttempts)
	var last *Attempt
	for n := 1; ; n++ {
		if n > 1 {
			switch {
			case n > attempts, f.Budget != nil && !f.Budget.Withdraw():
				return last, ErrUnanswered
			case !f.pause(ctx, n-1):
				return last, context.Cause(ctx)
			}
		}
		if ctx.Err() != nil {
			return last, context.Cause(ctx)
		}
		a, err := plan.Next(ctx, n)
		if err != nil {
			return last, err
		}
		if a == nil {
			return last, ErrUnanswered
		}
		a.N, last = n, a
		f.try(w, r, a, judge, relay)
		if plan.Done != nil {
			plan.Done(a)
		}
		switch {
		case a.Verdict == Accept:
			return a, a.Err
		case ctx.Err() != nil:
			return a, context.Cause(ctx)
		case a.Verdict != Retry:
			return a, ErrUnanswered
		}
	}
}

// pause waits before retry number retry, and reports false if the client
// left.
func (f *Forwarder) pause(ctx context.Context, retry int) bool {
	if f.Backoff <= 0 {
		return true
	}
	timer := time.NewTimer(retryDelay(f.Backoff, retry))
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// try makes one attempt and, when it is accepted, relays it.
func (f *Forwarder) try(w http.ResponseWriter, r *http.Request, a *Attempt, judge func(*Attempt) Verdict, relay func(http.ResponseWriter, *Attempt) error) {
	defer func() { a.Ended = time.Now() }()
	if a.Request == nil {
		a.Err, a.Kind, a.Verdict = errors.New("lane: Attempt.Request is nil"), BadRequest, Reject
		return
	}
	ctx, cancel := context.WithCancelCause(a.Request.Context())
	defer cancel(nil)
	stop := context.AfterFunc(r.Context(), func() { cancel(errCanceled) })
	defer stop()

	var headerTimer *time.Timer
	if f.HeaderTimeout > 0 {
		headerTimer = time.AfterFunc(f.HeaderTimeout, func() { cancel(errTimeout) })
	}
	var gotConn atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { gotConn.Store(true) }}
	transport := a.Transport
	if transport == nil {
		transport = f.Transport
	}
	if transport == nil {
		transport = defaultForwardTransport()
	}
	a.Sent = time.Now()
	res, err := transport.RoundTrip(a.Request.WithContext(httptrace.WithClientTrace(ctx, trace)))
	if headerTimer != nil && !headerTimer.Stop() && err == nil {
		_ = res.Body.Close()
		res, err = nil, errTimeout
	}
	if err != nil {
		a.Err, a.Kind = err, classifyAttempt(r.Context(), ctx, gotConn.Load(), err).kind
		a.Verdict = verdict(judge, a)
		return
	}
	a.Responded = time.Now()
	body := &attemptBody{src: res.Body, a: a}
	if f.IdleTimeout > 0 {
		body.d = f.IdleTimeout
		body.idle = time.AfterFunc(body.d, func() { cancel(errExpired) })
		defer body.idle.Stop()
	}
	res.Body = body
	a.Response = res
	defer res.Body.Close()

	if limit := orDefault(f.ErrorBodyBytes, defaultErrorBody); res.StatusCode >= 400 && limit > 0 {
		var timer *time.Timer
		if f.IdleTimeout <= 0 {
			d := f.HeaderTimeout
			if d <= 0 {
				d = 10 * time.Second
			}
			timer = time.AfterFunc(d, func() { cancel(errExpired) })
		}
		a.ErrorBody, err = io.ReadAll(io.LimitReader(body, int64(limit)))
		if timer != nil && !timer.Stop() && err == nil {
			cancel(errExpired)
			err = errExpired
		}
		if err != nil {
			a.Err, a.Kind = err, readKind(r.Context(), ctx)
		}
		res.Body = &prefixBody{Reader: io.MultiReader(bytes.NewReader(a.ErrorBody), body), Closer: body}
	}
	if a.Verdict = verdict(judge, a); a.Verdict != Accept {
		return
	}
	rw := &relayWriter{w: w, a: a, header: http.Header{}}
	err = relay(rw, a)
	switch {
	case err == nil:
		rw.commit()
	case a.Written():
		a.Err, a.Kind = err, relayKind(r.Context(), ctx, a)
	default:
		// Nothing reached the client: another attempt may still answer.
		a.Err, a.Kind = err, relayKind(r.Context(), ctx, a)
		if a.Verdict = verdict(judge, a); a.Verdict == Accept {
			rw.commit()
		}
	}
}

// verdict judges a, counting an accepted attempt without a response as
// rejected.
func verdict(judge func(*Attempt) Verdict, a *Attempt) Verdict {
	v := judge(a)
	switch {
	case v == Accept && a.Response == nil:
		return Reject
	case v < Accept || v > Reject:
		return Reject
	}
	return v
}

// classifyAttempt explains err, which ended an attempt without a response.
func classifyAttempt(client, attempt context.Context, gotConn bool, err error) *proxyError {
	if client.Err() != nil {
		return errCanceled
	}
	if e, ok := context.Cause(attempt).(*proxyError); ok {
		return e
	}
	if e, ok := err.(*proxyError); ok {
		return e
	}
	msg := err.Error()
	if !gotConn {
		_, verify := errors.AsType[*tls.CertificateVerificationError](err)
		_, header := errors.AsType[tls.RecordHeaderError](err)
		if verify || header || strings.Contains(msg, "tls: ") || strings.Contains(msg, "TLS handshake") {
			return errTLS
		}
		return errDial
	}
	if strings.Contains(msg, "malformed") || strings.Contains(msg, "PROTOCOL_ERROR") {
		return errProtocol
	}
	return errReset
}

// readKind explains a failure to read a response body.
func readKind(client, attempt context.Context) ErrorKind {
	if client.Err() != nil {
		return Canceled
	}
	if e, ok := context.Cause(attempt).(*proxyError); ok {
		return e.kind
	}
	return Reset
}

// relayKind explains Relay's error: the upstream's body broke, the client
// left, or else the relay itself failed, which counts as a protocol error of
// the upstream's response.
func relayKind(client, attempt context.Context, a *Attempt) ErrorKind {
	switch {
	case client.Err() != nil:
		return Canceled
	case a.readErr.Load() != nil:
		return readKind(client, attempt)
	}
	return ProtocolError
}

// attemptBody is the body of an attempt's response. It notes the first read
// error and keeps the idle timer from firing while bytes arrive.
type attemptBody struct {
	src  io.ReadCloser
	a    *Attempt
	idle *time.Timer
	d    time.Duration
}

func (b *attemptBody) Read(p []byte) (int, error) {
	n, err := b.src.Read(p)
	if n > 0 && b.idle != nil {
		b.idle.Reset(b.d)
	}
	if err != nil && err != io.EOF {
		b.a.readErr.CompareAndSwap(nil, &err)
	}
	return n, err
}

func (b *attemptBody) Close() error { return b.src.Close() }

// prefixBody reads the part of a body read ahead, then the rest.
type prefixBody struct {
	io.Reader
	io.Closer
}

// relayWriter is the ResponseWriter of Relay. It holds the status and header
// back until the first byte of the body, or until Relay returns without
// error, so that a relay that fails before then leaves the client untouched.
type relayWriter struct {
	w         http.ResponseWriter
	a         *Attempt
	header    http.Header // until committed
	status    int
	committed bool
}

func (rw *relayWriter) Header() http.Header {
	if rw.committed {
		return rw.w.Header()
	}
	return rw.header
}

func (rw *relayWriter) WriteHeader(status int) {
	switch {
	case rw.committed:
		rw.w.WriteHeader(status) // let net/http report the superfluous call
	case status >= 100 && status < 200:
		// 1xx responses are not forwarded.
	case rw.status == 0:
		rw.status = status
	}
}

func (rw *relayWriter) Write(p []byte) (int, error) {
	if len(p) == 0 && !rw.committed {
		return 0, nil
	}
	rw.commit()
	return rw.w.Write(p)
}

// Flush flushes what was written. Before the first byte there is nothing to
// flush, and the held status stays held.
func (rw *relayWriter) Flush() { _ = rw.FlushError() }

// FlushError is Flush for http.ResponseController.
func (rw *relayWriter) FlushError() error {
	if !rw.committed {
		return nil
	}
	return http.NewResponseController(rw.w).Flush()
}

// Unwrap returns the client's ResponseWriter, for http.ResponseController.
func (rw *relayWriter) Unwrap() http.ResponseWriter { return rw.w }

// commit sends the held status and header.
func (rw *relayWriter) commit() {
	if rw.committed {
		return
	}
	rw.committed = true
	rw.a.FirstByte = time.Now()
	h := rw.w.Header()
	maps.Copy(h, rw.header)
	rw.w.WriteHeader(orDefault(rw.status, http.StatusOK))
}

// copyBuffers holds the buffers of CopyResponse.
var copyBuffers conc.BufferPool

// CopyResponse writes a.Response to w as it is, without its hop-by-hop
// headers, with its trailers, and flushing as it goes when it is a stream or
// of unknown length. It is the Relay of a [Plan] without its own, and a Relay
// of one may call it for the responses it does not transform.
func CopyResponse(w http.ResponseWriter, a *Attempt) error {
	res := a.Response
	removeHopByHop(res.Header)
	h := w.Header()
	addHeaders(h, res.Header)
	if _, ok := h["Content-Type"]; !ok {
		h["Content-Type"] = nil // don't let the server guess one
	}
	announced := len(res.Trailer)
	for k := range res.Trailer {
		h.Add("Trailer", k)
	}
	if len(res.Trailer) > 0 {
		h.Del("Content-Length") // trailers need a chunked response
	}
	w.WriteHeader(res.StatusCode)
	flush := isEventStream(res.Header) || res.ContentLength < 0
	rc := http.NewResponseController(w)
	buf := copyBuffers.Get(copyBufferSize)
	defer copyBuffers.Put(buf)
	for {
		n, rerr := res.Body.Read(*buf)
		if n > 0 {
			if _, err := w.Write((*buf)[:n]); err != nil {
				return err
			}
			if flush {
				_ = rc.Flush()
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return rerr
		}
	}
	if len(res.Trailer) > 0 {
		_ = rc.Flush()
		h = w.Header() // the header map changes when the response starts
		for k, v := range res.Trailer {
			if len(res.Trailer) != announced {
				k = http.TrailerPrefix + k
			}
			h[k] = v
		}
	}
	return nil
}

// RetryAfter reads how long a response asks to wait before the next request,
// from its Retry-After header in seconds or as an HTTP date, measured from
// now. ok is false without a valid header; a date in the past is zero.
func RetryAfter(h http.Header, now time.Time) (d time.Duration, ok bool) {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if v == "" {
		return 0, false
	}
	if s, err := strconv.ParseInt(v, 10, 64); err == nil {
		if s < 0 {
			return 0, false
		}
		return time.Duration(min(s, int64(1<<63-1)/int64(time.Second))) * time.Second, true
	}
	t, err := http.ParseTime(v)
	if err != nil {
		return 0, false
	}
	return max(t.Sub(now), 0), true
}

// retryDelay returns the jittered wait before retry number retry: half to all
// of base doubled per retry, at most ten times base, saturating rather than
// overflowing for a huge base.
func retryDelay(base time.Duration, retry int) time.Duration {
	factor := min(time.Duration(1)<<min(retry-1, 4), 10)
	d := time.Duration(math.MaxInt64)
	if base <= d/factor {
		d = base * factor
	}
	return d/2 + rand.N(d/2+1)
}
