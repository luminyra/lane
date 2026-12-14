package lane

import (
	"crypto/tls"
	"io"
	"net/http"
	"testing"
	"time"
)

func TestGRPCBidirectional(t *testing.T) {
	up := backend(t, grpcEcho)
	secure, tlsConfig := tlsBackend(t, grpcEcho)
	for _, tc := range []struct {
		proto Protocol
		addr  string
	}{{H2C, addr(up)}, {H2, addr(secure)}} {
		results := make(chan Result, 1)
		cfg := simple(cluster1("a", tc.proto, tc.addr))
		cfg.Routes[0].Timeout = 30 * time.Millisecond // must not apply to gRPC
		cfg.Routes[0].IdleTimeout = time.Minute
		cfg.Routes[0].Retry = &RetryPolicy{AllowNonIdempotent: true, BufferBytes: 16}
		opts := Options{Observer: observer(results)}
		if tc.proto == H2 {
			opts.TLS = map[string]*tls.Config{"a": tlsConfig}
		}
		s := front(t, newProxy(t, opts, cfg))

		pr, pw := io.Pipe()
		res, err := client(t, H2C).Do(grpcRequest(t, s.URL+"/echo.Echo/Chat", pr))
		if err != nil {
			t.Fatal(err)
		}
		// Ping-pong: each reply must arrive while the request is still open.
		for i, msg := range []string{"a", "b", "a longer message than the replay buffer holds", "c"} {
			if i == 1 {
				time.Sleep(60 * time.Millisecond)
			}
			if _, err := pw.Write(frame(msg)); err != nil {
				t.Fatal(err)
			}
			got, err := readFrame(res.Body)
			if err != nil || got != "echo:"+msg {
				t.Fatal(tc.proto, got, err)
			}
		}
		pw.Close()
		if _, err := readFrame(res.Body); err != io.EOF {
			t.Fatal(err)
		}
		res.Body.Close()
		if got := res.Trailer.Get("Grpc-Status"); got != "0" {
			t.Error("status", got)
		}
		if r := <-results; !r.GRPC || r.GRPCStatus != 0 || r.Error != NoError || r.Status != 200 {
			t.Errorf("%+v", r)
		}
	}
}

func TestGRPCUnary(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		msg, _ := readFrame(r.Body)
		switch r.URL.Path {
		case "/s/Fail":
			grpcReply(w, "", 5)
		case "/s/Slow":
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		default:
			grpcReply(w, "hi "+msg+" "+r.Header.Get("Te"), 0)
		}
	})
	results := make(chan Result, 1)
	s := front(t, newProxy(t, Options{Observer: observer(results)}, simple(cluster1("a", H2C, addr(up)))))
	call := func(method string, headers ...string) (*http.Response, string) {
		req := grpcRequest(t, s.URL+method, io.NopCloser(io.MultiReader(&sliceReader{frame("bob")})))
		for i := 0; i < len(headers); i += 2 {
			req.Header.Set(headers[i], headers[i+1])
		}
		return do(t, client(t, H2C), req)
	}
	res, body := call("/s/Hello")
	if body != string(frame("hi bob trailers")) || grpcStatus(res) != "0" {
		t.Error(body, res.Trailer)
	}
	<-results
	res, body = call("/s/Fail")
	if body != "" || res.Header.Get("Grpc-Status") != "5" {
		t.Error("trailers-only:", res.Header, body)
	}
	if r := <-results; r.GRPCStatus != 5 || r.Error != NoError {
		t.Errorf("%+v", r)
	}
	// The client's deadline is enforced by the proxy too.
	res, _ = call("/s/Slow", "Grpc-Timeout", "50m")
	if grpcStatus(res) != "4" {
		t.Error("deadline:", res.Header)
	}
	if r := <-results; r.Error != Timeout {
		t.Errorf("%+v", r)
	}
}

type sliceReader struct{ b []byte }

func (r *sliceReader) Read(p []byte) (int, error) {
	if len(r.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.b)
	r.b = r.b[n:]
	return n, nil
}

func TestGRPCTimeoutHeader(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"1H": time.Hour, "2M": 2 * time.Minute, "3S": 3 * time.Second, "4m": 4 * time.Millisecond,
		"5u": 5 * time.Microsecond, "6n": 6, "0S": 1,
		"": 0, "S": 0, "1x": 0, "aS": 0, "123456789S": 0, "99999999H": 0,
	} {
		got, ok := grpcTimeout(in)
		if got != want || ok != (want != 0) {
			t.Error(in, got, ok)
		}
	}
}

func TestGRPCMessage(t *testing.T) {
	if got := grpcMessage("50% ü\n"); got != "50%25 %C3%BC%0A" {
		t.Error(got)
	}
}
