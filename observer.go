package lane

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"time"
)

// Observer is told of every request the Proxy serves, for metrics, access
// logs and traces.
type Observer interface {
	// Observe is called when a request arrives. route is the name of the
	// matched route, or "" when none matched. The returned function, which
	// may be nil, is called once when the request ends.
	Observe(r *http.Request, route string) (done func(Result))
}

// Result describes how a request ended.
type Result struct {
	Route, Cluster string
	// Endpoint is the address of the last endpoint tried, or "".
	Endpoint string
	// Status is the status sent to the client.
	Status int
	// GRPC reports a gRPC call, and GRPCStatus its status code, or -1 when
	// it ended without one.
	GRPC       bool
	GRPCStatus int
	// Error says why the proxy failed to complete the request; NoError when
	// the upstream answered, whatever its status.
	Error ErrorKind
	// Retries counts the attempts after the first, and RetryCause is why the
	// last of them was made: NoError for a retried status or gRPC code.
	Retries    int
	RetryCause ErrorKind
	Duration   time.Duration
}

type observationKey struct{}

// observation collects a Result while a request is served. It is also the
// ResponseWriter, to see the status.
type observation struct {
	http.ResponseWriter
	result Result
}

func (o *observation) Unwrap() http.ResponseWriter { return o.ResponseWriter }

func (o *observation) WriteHeader(status int) {
	if o.result.Status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		o.result.Status = status
		if o.result.GRPC {
			o.status(o.Header().Get("Grpc-Status"))
		}
	}
	o.ResponseWriter.WriteHeader(status)
}

func (o *observation) Write(b []byte) (int, error) {
	if o.result.Status == 0 {
		o.result.Status = http.StatusOK
	}
	return o.ResponseWriter.Write(b)
}

func (o *observation) FlushError() error {
	if o.result.Status == 0 {
		o.result.Status = http.StatusOK
	}
	return http.NewResponseController(o.ResponseWriter).Flush()
}

func (o *observation) Flush() { _ = o.FlushError() }

func (o *observation) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(o.ResponseWriter).Hijack()
}

// status records a grpc-status value.
func (o *observation) status(v string) {
	if n, ok := parseStatus(v); ok {
		o.result.GRPCStatus = n
	}
}

func parseStatus(v string) (int, bool) {
	if len(v) == 0 || len(v) > 3 {
		return 0, false
	}
	n := 0
	for i := range len(v) {
		if v[i] < '0' || v[i] > '9' {
			return 0, false
		}
		n = n*10 + int(v[i]-'0')
	}
	return n, true
}

// observationOf returns the observation of r, or nil without an Observer.
func observationOf(ctx context.Context) *observation {
	o, _ := ctx.Value(observationKey{}).(*observation)
	return o
}
