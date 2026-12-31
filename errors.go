package lane

import (
	"maps"
	"net/http"
	"strconv"
	"strings"

	"github.com/luminyra/trans"
)

// ErrorKind classifies why the proxy could not complete a request. The names
// follow the error.type values of github.com/luminyra/obs/telemetry's proxy
// metrics.
type ErrorKind uint8

// The kinds of failure.
const (
	NoError       ErrorKind = iota // the upstream answered
	Timeout                        // a time limit passed
	Connect                        // no connection to the upstream
	Reset                          // the upstream connection or stream broke
	TLSError                       // the TLS handshake or certificate check failed
	ProtocolError                  // the upstream broke the protocol
	NoUpstream                     // no endpoint to send to
	Overflow                       // the cluster's request limit refused it
	Canceled                       // the client went away
	NoRoute                        // no route matched
	BadRequest                     // the client's request was unusable
	Unready                        // no configuration is applied
	errorKinds
)

var kindNames = [errorKinds]string{
	"", "timeout", "connect", "reset", "tls", "protocol", "no_healthy_upstream", "overflow",
	"canceled", "no_route", "bad_request", "unready",
}

// String returns a name such as "timeout", or "" for NoError.
func (k ErrorKind) String() string {
	if k >= errorKinds {
		return "_OTHER"
	}
	return kindNames[k]
}

// proxyError is a response the proxy makes itself.
type proxyError struct {
	kind    ErrorKind
	reason  string // names the error for Options.ErrorMessage
	status  int
	code    trans.Code
	message string
}

func (e *proxyError) Error() string { return "lane: " + e.message }

// Problem makes trans.WriteError answer with the error's own status.
func (e *proxyError) Problem() *trans.Problem {
	return &trans.Problem{Status: e.status, Code: e.code, Message: e.message}
}

var (
	errNoRoute    = newProxyError(NoRoute, "NO_ROUTE", http.StatusNotFound, trans.NotFound, "no route matches the request")
	errUnready    = newProxyError(Unready, "NOT_READY", http.StatusServiceUnavailable, trans.Unavailable, "the proxy has no configuration")
	errPath       = newProxyError(BadRequest, "INVALID_PATH", http.StatusBadRequest, trans.InvalidArgument, "the path has dot or empty segments")
	errConnect    = newProxyError(BadRequest, "CONNECT_UNSUPPORTED", http.StatusMethodNotAllowed, trans.Unimplemented, "CONNECT is not supported")
	errUpgrade    = newProxyError(BadRequest, "INVALID_UPGRADE", http.StatusBadRequest, trans.InvalidArgument, "the upgrade protocol is invalid")
	errBody       = newProxyError(BadRequest, "UNREADABLE_BODY", http.StatusBadRequest, trans.InvalidArgument, "the request body could not be read")
	errTooLarge   = newProxyError(BadRequest, "BODY_TOO_LARGE", http.StatusRequestEntityTooLarge, trans.ResourceExhausted, "the request body is too large")
	errRequest    = newProxyError(BadRequest, "INVALID_REQUEST", http.StatusBadRequest, trans.InvalidArgument, "the method, the host or a trailer name is invalid")
	errHeaders    = newProxyError(BadRequest, "HEADERS_TOO_LARGE", http.StatusRequestHeaderFieldsTooLarge, trans.ResourceExhausted, "the request headers are too large for the upstream")
	errSlowBody   = newProxyError(BadRequest, "SLOW_BODY", http.StatusRequestTimeout, trans.DeadlineExceeded, "the request body did not arrive in time")
	errNoUpstream = newProxyError(NoUpstream, "NO_HEALTHY_UPSTREAM", http.StatusServiceUnavailable, trans.Unavailable, "no healthy upstream")
	errOverflow   = newProxyError(Overflow, "OVERFLOW", http.StatusServiceUnavailable, trans.Unavailable, "too many requests in flight")
	errCanceled   = newProxyError(Canceled, "CANCELED", 499, trans.Canceled, "the client canceled the request")
	errTimeout    = newProxyError(Timeout, "UPSTREAM_TIMEOUT", http.StatusGatewayTimeout, trans.DeadlineExceeded, "the upstream did not answer in time")
	errExpired    = newProxyError(Timeout, "TIME_LIMIT", http.StatusGatewayTimeout, trans.DeadlineExceeded, "the call's time limit passed")
	errDial       = newProxyError(Connect, "CONNECT_FAILED", http.StatusBadGateway, trans.Unavailable, "could not connect to the upstream")
	errTLS        = newProxyError(TLSError, "TLS_FAILED", http.StatusBadGateway, trans.Unavailable, "could not connect to the upstream securely")
	errReset      = newProxyError(Reset, "CONNECTION_FAILED", http.StatusBadGateway, trans.Unavailable, "the upstream connection failed")
	errGaveUp     = newProxyError(Reset, errReset.reason, errReset.status, errReset.code, errReset.message) // maybe for the client's sake
	errProtocol   = newProxyError(ProtocolError, "INVALID_RESPONSE", http.StatusBadGateway, trans.Unavailable, "the upstream sent an invalid response")
)

// messages holds the message of each error by its reason.
var messages = map[string]string{}

func newProxyError(kind ErrorKind, reason string, status int, code trans.Code, message string) *proxyError {
	messages[reason] = message
	return &proxyError{kind, reason, status, code, message}
}

// ErrorMessages returns the reason and message of every response that a
// [Proxy] makes itself, so that a program can check that its translations
// for [Options.ErrorMessage] are complete.
func ErrorMessages() map[string]string { return maps.Clone(messages) }

// isGRPC reports whether the request is a native gRPC call.
func isGRPC(h http.Header) bool {
	v := h["Content-Type"]
	if len(v) == 0 {
		return false
	}
	rest, ok := strings.CutPrefix(v[0], "application/grpc")
	return ok && (rest == "" || rest[0] == '+' || rest[0] == ';')
}

// writeError answers with e: as a trailers-only response to a gRPC call, and
// as problem details otherwise. It must be called before the response starts.
func (p *Proxy) writeError(w http.ResponseWriter, r *http.Request, grpc bool, e *proxyError) {
	message := p.errorMessage(r, e)
	if !grpc {
		if message != e.message {
			said := *e
			said.message = message
			e = &said
		}
		trans.WriteError(w, r, e)
		return
	}
	code := e.code
	if e.reason == errNoRoute.reason {
		code = trans.Unimplemented
	}
	h := w.Header()
	h.Set("Content-Type", "application/grpc")
	h.Set("Grpc-Status", strconv.Itoa(int(code)))
	h.Set("Grpc-Message", grpcMessage(message))
	w.WriteHeader(http.StatusOK)
}

// errorMessage returns what the client of r is told about e.
func (p *Proxy) errorMessage(r *http.Request, e *proxyError) string {
	if p.opts.ErrorMessage == nil {
		return e.message
	}
	return p.opts.ErrorMessage(r, e.reason, e.message)
}

// grpcMessage percent-encodes a message as the gRPC protocol requires.
func grpcMessage(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := range len(s) {
		if c := s[i]; c >= ' ' && c <= '~' && c != '%' {
			b.WriteByte(c)
		} else {
			b.Write([]byte{'%', hex[c>>4], hex[c&15]})
		}
	}
	return b.String()
}
