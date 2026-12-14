package lane

import (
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
	errNoRoute    = &proxyError{NoRoute, http.StatusNotFound, trans.NotFound, "no route matches the request"}
	errUnready    = &proxyError{Unready, http.StatusServiceUnavailable, trans.Unavailable, "the proxy has no configuration"}
	errPath       = &proxyError{BadRequest, http.StatusBadRequest, trans.InvalidArgument, "the path has dot or empty segments"}
	errConnect    = &proxyError{BadRequest, http.StatusMethodNotAllowed, trans.Unimplemented, "CONNECT is not supported"}
	errUpgrade    = &proxyError{BadRequest, http.StatusBadRequest, trans.InvalidArgument, "the upgrade protocol is invalid"}
	errBody       = &proxyError{BadRequest, http.StatusBadRequest, trans.InvalidArgument, "the request body could not be read"}
	errTooLarge   = &proxyError{BadRequest, http.StatusRequestEntityTooLarge, trans.ResourceExhausted, "the request body is too large"}
	errNoUpstream = &proxyError{NoUpstream, http.StatusServiceUnavailable, trans.Unavailable, "no healthy upstream"}
	errOverflow   = &proxyError{Overflow, http.StatusServiceUnavailable, trans.Unavailable, "too many requests in flight"}
	errCanceled   = &proxyError{Canceled, 499, trans.Canceled, "the client canceled the request"}
	errTimeout    = &proxyError{Timeout, http.StatusGatewayTimeout, trans.DeadlineExceeded, "the upstream did not answer in time"}
	errExpired    = &proxyError{Timeout, http.StatusGatewayTimeout, trans.DeadlineExceeded, "the call's time limit passed"}
	errDial       = &proxyError{Connect, http.StatusBadGateway, trans.Unavailable, "could not connect to the upstream"}
	errTLS        = &proxyError{TLSError, http.StatusBadGateway, trans.Unavailable, "could not connect to the upstream securely"}
	errReset      = &proxyError{Reset, http.StatusBadGateway, trans.Unavailable, "the upstream connection failed"}
	errProtocol   = &proxyError{ProtocolError, http.StatusBadGateway, trans.Unavailable, "the upstream sent an invalid response"}
)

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
func writeError(w http.ResponseWriter, r *http.Request, grpc bool, e *proxyError) {
	if !grpc {
		trans.WriteError(w, r, e)
		return
	}
	code := e.code
	if e == errNoRoute {
		code = trans.Unimplemented
	}
	h := w.Header()
	h.Set("Content-Type", "application/grpc")
	h.Set("Grpc-Status", strconv.Itoa(int(code)))
	h.Set("Grpc-Message", grpcMessage(e.message))
	w.WriteHeader(http.StatusOK)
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
