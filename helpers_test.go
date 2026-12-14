package lane

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

var quiet = slog.New(slog.DiscardHandler)

func protocols(p ...Protocol) *http.Protocols {
	var out http.Protocols
	for _, v := range p {
		switch v {
		case HTTP1:
			out.SetHTTP1(true)
		case H2:
			out.SetHTTP2(true)
		case H2C:
			out.SetUnencryptedHTTP2(true)
		}
	}
	return &out
}

// backend starts a server speaking HTTP/1.1 and h2c.
func backend(t testing.TB, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	s := httptest.NewUnstartedServer(h)
	s.Config.Protocols = protocols(HTTP1, H2C)
	s.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	s.Start()
	t.Cleanup(s.Close)
	return s
}

// tlsBackend starts an HTTPS server speaking HTTP/1.1 and h2, and returns the
// client configuration that trusts it.
func tlsBackend(t testing.TB, h http.HandlerFunc) (*httptest.Server, *tls.Config) {
	t.Helper()
	s := httptest.NewUnstartedServer(h)
	s.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	s.EnableHTTP2 = true
	s.StartTLS()
	t.Cleanup(s.Close)
	pool := x509.NewCertPool()
	pool.AddCert(s.Certificate())
	return s, &tls.Config{RootCAs: pool}
}

func addr(s *httptest.Server) string { return s.Listener.Addr().String() }

// deadAddr returns an address that refuses connections.
func deadAddr(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := l.Addr().String()
	l.Close()
	return a
}

func cluster1(name string, proto Protocol, addrs ...string) Cluster {
	c := Cluster{Name: name, Protocol: proto}
	for _, a := range addrs {
		c.Endpoints = append(c.Endpoints, Endpoint{Address: a})
	}
	return c
}

// simple routes everything to one cluster.
func simple(c Cluster) Config {
	return Config{Routes: []Route{{Name: "all", Cluster: c.Name}}, Clusters: []Cluster{c}}
}

func newProxy(t testing.TB, opts Options, cfg Config) *Proxy {
	t.Helper()
	if opts.Logger == nil {
		opts.Logger = quiet
	}
	p := New(opts)
	t.Cleanup(func() { p.Close() })
	if err := p.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	return p
}

// front serves a proxy over HTTP/1.1 and h2c.
func front(t testing.TB, h http.Handler) *httptest.Server {
	t.Helper()
	s := httptest.NewUnstartedServer(h)
	s.Config.Protocols = protocols(HTTP1, H2C)
	s.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	s.Start()
	t.Cleanup(s.Close)
	return s
}

func client(t testing.TB, p Protocol) *http.Client {
	tr := &http.Transport{Protocols: protocols(p), DisableCompression: true}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr, Timeout: 20 * time.Second}
}

func do(t testing.TB, c *http.Client, req *http.Request) (*http.Response, string) {
	t.Helper()
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res, string(body)
}

func request(t testing.TB, method, url string, body io.Reader, headers ...string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		if headers[i] == "Host" {
			req.Host = headers[i+1]
			continue
		}
		req.Header.Add(headers[i], headers[i+1])
	}
	return req
}

func get(t testing.TB, url string, headers ...string) (*http.Response, string) {
	t.Helper()
	return do(t, client(t, HTTP1), request(t, "GET", url, nil, headers...))
}

// frame is a gRPC length-prefixed message.
func frame(msg string) []byte {
	return append(binary.BigEndian.AppendUint32([]byte{0}, uint32(len(msg))), msg...)
}

func readFrame(r io.Reader) (string, error) {
	var h [5]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return "", err
	}
	msg := make([]byte, binary.BigEndian.Uint32(h[1:]))
	_, err := io.ReadFull(r, msg)
	return string(msg), err
}

func grpcRequest(t testing.TB, url string, body io.Reader) *http.Request {
	return request(t, "POST", url, body, "Content-Type", "application/grpc", "Te", "trailers")
}

// grpcStatus returns the status of a gRPC response whose body has been read.
func grpcStatus(res *http.Response) string {
	if v := res.Header.Get("Grpc-Status"); v != "" {
		return v
	}
	return res.Trailer.Get("Grpc-Status")
}

// grpcReply answers with one message and a status.
func grpcReply(w http.ResponseWriter, msg string, status int) {
	w.Header().Set("Content-Type", "application/grpc")
	if msg == "" {
		w.Header().Set("Grpc-Status", strconv.Itoa(status))
		w.WriteHeader(200)
		return
	}
	w.Write(frame(msg))
	w.Header().Set(http.TrailerPrefix+"Grpc-Status", strconv.Itoa(status))
}

// grpcEcho is a bidirectional echo: each request message is answered at once.
func grpcEcho(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/grpc")
	w.WriteHeader(200)
	rc := http.NewResponseController(w)
	rc.Flush()
	for {
		msg, err := readFrame(r.Body)
		if err != nil {
			break
		}
		w.Write(frame("echo:" + msg))
		rc.Flush()
	}
	w.Header().Set(http.TrailerPrefix+"Grpc-Status", "0")
}

// healthServer answers grpc.health.v1.Health/Check with status.
func healthServer(status func() byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != grpcHealthPath {
			io.WriteString(w, "app")
			return
		}
		body, _ := io.ReadAll(r.Body)
		if !bytes.Equal(body, healthRequest("svc")) {
			grpcReply(w, "", 3)
			return
		}
		grpcReply(w, string([]byte{0x08, status()}), 0)
	}
}

func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func contains(t testing.TB, s, part string) {
	t.Helper()
	if !strings.Contains(s, part) {
		t.Errorf("%q does not contain %q", s, part)
	}
}

func newRecorder() *httptest.ResponseRecorder { return httptest.NewRecorder() }

type observer chan Result

func (o observer) Observe(*http.Request, string) func(Result) {
	return func(r Result) { o <- r }
}
