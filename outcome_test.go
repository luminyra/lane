package lane

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestClientDeadline(t *testing.T) {
	for _, tc := range []struct {
		h    http.Header
		want time.Duration
		ok   bool
	}{
		{http.Header{}, 0, false},
		{http.Header{"Grpc-Timeout": {"20m"}}, 20 * time.Millisecond, true},
		{http.Header{"Connect-Timeout-Ms": {"30"}}, 30 * time.Millisecond, true},
		{http.Header{"Grpc-Timeout": {"2S"}, "Connect-Timeout-Ms": {"30"}}, 30 * time.Millisecond, true},
		{http.Header{"Grpc-Timeout": {"soon"}}, 0, true},
		{http.Header{"Connect-Timeout-Ms": {"soon"}}, 0, true},
		{http.Header{"Connect-Timeout-Ms": {"9000000000000000000"}}, math.MaxInt64, true},
	} {
		if got, ok := ClientDeadline(tc.h); got != tc.want || ok != tc.ok {
			t.Errorf("%v: %v, %v", tc.h, got, ok)
		}
	}
}

// judged serves cfg with outlier detection that ejects an endpoint at its
// first failure, and reports how each request ended for the middleware.
func judged(t *testing.T, cfg Config) (url string, inconclusive chan bool, ejected func() bool) {
	t.Helper()
	p, inconclusive, ejected := judgedProxy(t, cfg)
	return front(t, p).URL, inconclusive, ejected
}

func judgedProxy(t *testing.T, cfg Config) (p *Proxy, inconclusive chan bool, ejected func() bool) {
	t.Helper()
	cfg.Clusters[0].Outlier = &Outlier{ConsecutiveFailures: 1, MaxEjectedFraction: 1}
	inconclusive = make(chan bool, 1)
	p = newProxy(t, Options{Wrap: func(_ Route, next http.Handler) (http.Handler, error) {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, o := WithOutcome(r.Context())
			defer func() { inconclusive <- o.Inconclusive() }()
			next.ServeHTTP(w, r.WithContext(ctx))
		}), nil
	}}, cfg)
	return p, inconclusive, func() bool {
		return slices.ContainsFunc(p.Status().Clusters[0].Endpoints, func(e EndpointStatus) bool { return e.Ejected })
	}
}

// A time limit that passes while the client still owes the body, or that the
// client used up with sending it, is not held against the endpoint.
func TestSlowBody(t *testing.T) {
	const limit = 400 * time.Millisecond
	release := make(chan struct{})
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/deaf" {
			_, _ = io.Copy(io.Discard, r.Body)
		}
		select {
		case <-release:
		case <-time.After(20 * time.Second):
		}
	})
	t.Cleanup(func() { close(release) })
	limits := map[string]func(*Route){
		"timeout":                 func(r *Route) { r.Timeout = limit },
		"response_header_timeout": func(r *Route) { r.ResponseHeaderTimeout = limit },
		"per_try_timeout":         func(r *Route) { r.Retry = &RetryPolicy{Attempts: 2, PerTryTimeout: limit} },
	}
	for name, set := range limits {
		for _, tc := range []struct {
			what, path string
			size       int
			pause      time.Duration // before the last byte; 0 never sends it
			status     int
		}{
			{"unfinished", "/", 20 << 10, 0, http.StatusRequestTimeout},
			{"finished late", "/", 20 << 10, limit * 3 / 4, http.StatusRequestTimeout},
			{"whole", "/", 20 << 10, time.Nanosecond, http.StatusGatewayTimeout},
			{"not read by the upstream", "/deaf", 64 << 20, 0, http.StatusGatewayTimeout},
		} {
			for _, proto := range []Protocol{HTTP1, H2C} {
				t.Run(fmt.Sprint(name, " ", tc.what, " ", proto), func(t *testing.T) {
					t.Parallel()
					cfg := simple(cluster1("a", proto, addr(up)))
					set(&cfg.Routes[0])
					url, inconclusive, ejected := judged(t, cfg)
					body, send := io.Pipe()
					defer send.Close()
					go func() {
						_, _ = send.Write(make([]byte, tc.size-1))
						if tc.pause > 0 {
							time.Sleep(tc.pause)
							_, _ = send.Write([]byte{0})
							_ = send.Close()
						}
					}()
					req := request(t, "POST", url+tc.path, body)
					req.ContentLength = int64(tc.size)
					res, err := client(t, H2C).Do(req)
					if err != nil {
						t.Fatal(err)
					}
					defer res.Body.Close()
					client := tc.status == http.StatusRequestTimeout
					if res.StatusCode != tc.status {
						t.Errorf("status %d", res.StatusCode)
					}
					if got := <-inconclusive; got != client {
						t.Errorf("inconclusive = %v", got)
					}
					if ejected() == client {
						t.Errorf("ejected = %v", !client)
					}
				})
			}
		}
	}
}

// HTTP/1.1 clients are read on the side.
func TestSlowBodyHTTP1(t *testing.T) {
	up := backend(t, func(_ http.ResponseWriter, r *http.Request) { _, _ = io.Copy(io.Discard, r.Body) })
	cfg := simple(cluster1("a", HTTP1, addr(up)))
	cfg.Routes[0].Timeout = 100 * time.Millisecond
	url, inconclusive, ejected := judged(t, cfg)
	conn, err := net.Dial("tcp", strings.TrimPrefix(url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(conn, "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 20000\r\n\r\nx")
	line := make([]byte, len("HTTP/1.1 408"))
	if _, err := io.ReadFull(conn, line); err != nil || string(line) != "HTTP/1.1 408" {
		t.Errorf("%q %v", line, err)
	}
	conn.Close()
	if !<-inconclusive || ejected() {
		t.Error("held against the endpoint")
	}
}

func TestOutcome(t *testing.T) {
	const short = 50 * time.Millisecond
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		hang := func() {
			select {
			case <-r.Context().Done():
			case <-time.After(20 * time.Second):
			}
		}
		switch r.URL.Path {
		case "/hang":
			hang()
		case "/504":
			w.WriteHeader(http.StatusGatewayTimeout)
		case "/4":
			grpcReply(w, "", 4)
		case "/m4":
			grpcReply(w, "m", 4)
		case "/late":
			_ = http.NewResponseController(w).Flush()
			time.Sleep(time.Second * 7 / 10)
			grpcReply(w, "m", 4)
		case "/m14":
			grpcReply(w, "m", 14)
		case "/break":
			_, _ = io.WriteString(w, "part")
			_ = http.NewResponseController(w).Flush()
			time.Sleep(short)
			panic(http.ErrAbortHandler)
		case "/stall":
			_, _ = io.WriteString(w, "part")
			_ = http.NewResponseController(w).Flush()
			hang()
		case "/large":
			_, _ = io.Copy(w, bytes.NewReader(make([]byte, 64<<20)))
		case "/watch":
			w.Header().Set("Content-Type", "application/grpc")
			_ = http.NewResponseController(w).Flush()
			hang()
		}
	})
	for _, tc := range []struct {
		name, path string
		set        func(*Route)
		header     []string
		want       bool // inconclusive
	}{
		{"answered", "/", nil, nil, false},
		{"hung", "/hang", func(r *Route) { r.Timeout = short }, nil, false},
		{"hung, client's limit unrelated", "/hang", func(r *Route) { r.Timeout = short }, []string{"Grpc-Timeout", "1H"}, false},
		{"idle", "/hang", func(r *Route) { r.IdleTimeout = short }, nil, false},
		{"idle, client does not read", "/large", func(r *Route) { r.IdleTimeout = 20 * short }, nil, true},
		{"client does not read", "/large", func(r *Route) { r.Timeout = 40 * short }, nil, true},
		{"upstream stalls", "/stall", func(r *Route) { r.Timeout = 4 * short }, nil, false},
		{"client's gRPC limit", "/hang", nil, []string{"Content-Type", "application/grpc", "Grpc-Timeout", "1n"}, true},
		{"stream limit", "/watch", func(r *Route) { r.StreamTimeout = short }, []string{"Content-Type", "application/grpc"}, true},
		{"stream without a response", "/hang", func(r *Route) { r.StreamTimeout = short }, []string{"Content-Type", "application/grpc", "Grpc-Timeout", "1H"}, true},
		{"the same with a limit for it", "/hang", func(r *Route) { r.ResponseHeaderTimeout = short }, []string{"Content-Type", "application/grpc", "Grpc-Timeout", "1H"}, false},
		{"upstream at the client's limit", "/4", nil, []string{"Content-Type", "application/grpc", "Grpc-Timeout", "1n"}, true},
		{"in trailers at the client's limit", "/late", nil, []string{"Content-Type", "application/grpc", "Grpc-Timeout", "1S"}, true},
		{"upstream's own limit", "/4", nil, []string{"Content-Type", "application/grpc"}, false},
		{"failure within the client's limit", "/m14", nil, []string{"Content-Type", "application/grpc", "Grpc-Timeout", "1S"}, false},
		{"Connect", "/504", nil, []string{"Connect-Timeout-Ms", "0"}, true},
		{"upstream's limit, long before the client's", "/4", nil, []string{"Content-Type", "application/grpc", "Grpc-Timeout", "1H"}, false},
		{"the same in trailers", "/m4", nil, []string{"Content-Type", "application/grpc", "Grpc-Timeout", "1H"}, false},
		{"504 long before it", "/504", nil, []string{"Connect-Timeout-Ms", "3600000"}, false},
		{"504", "/504", nil, nil, false},
		{"broken off at the client's limit", "/break", nil, []string{"Connect-Timeout-Ms", "1"}, true},
		{"broken off before it", "/break", nil, []string{"Connect-Timeout-Ms", "60000"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := simple(cluster1("a", H2C, addr(up)))
			if tc.set != nil {
				tc.set(&cfg.Routes[0])
			}
			url, inconclusive, ejected := judged(t, cfg)
			res, err := client(t, H2C).Do(request(t, "GET", url+tc.path, nil, tc.header...))
			if err != nil {
				t.Fatal(err)
			}
			if tc.path == "/large" {
				time.Sleep(60 * short) // the client reads on once the limit has passed
			}
			_, _ = io.Copy(io.Discard, res.Body)
			if got := <-inconclusive; got != tc.want {
				t.Errorf("inconclusive = %v", got)
			}
			res.Body.Close()
			if tc.want && ejected() {
				t.Error("the endpoint was ejected")
			}
		})
	}
}

// raw sends an HTTP/1.1 request as it is written and returns the status.
func raw(t *testing.T, url, text string) int {
	t.Helper()
	conn, err := net.Dial("tcp", strings.TrimPrefix(url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = io.WriteString(conn, strings.ReplaceAll(text, "\n", "\r\n"))
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	return res.StatusCode
}

// What the transports or the upstream refuse for the client's sake is not
// held against the endpoint.
func TestUnusableRequest(t *testing.T) {
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { _, _ = io.Copy(io.Discard, r.Body) }))
	s.Config.Protocols = protocols(HTTP1, H2C)
	s.Config.MaxHeaderBytes = 32 << 10
	s.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	s.Start()
	t.Cleanup(s.Close)
	const chunked = "POST / HTTP/1.1\nHost: a\nConnection: close\nTransfer-Encoding: chunked\n"
	// The server passes these on from an HTTP/2 client, but Go's sends none.
	h2 := func(set func(*http.Request)) func(*testing.T, *Proxy) int {
		return func(_ *testing.T, p *Proxy) int {
			r := httptest.NewRequest("POST", "/", strings.NewReader("x"))
			set(r)
			w := newRecorder()
			p.ServeHTTP(w, r)
			return w.Code
		}
	}
	for _, tc := range []struct {
		name string
		send func(*testing.T, *Proxy) int
		want map[Protocol]int
	}{
		{"trailer name", func(t *testing.T, p *Proxy) int { return raw(t, front(t, p).URL, chunked+"Trailer: a b\n\n0\n\n") }, map[Protocol]int{HTTP1: 400, H2C: 400}},
		{"trailer that HTTP/2 forbids", func(t *testing.T, p *Proxy) int {
			return raw(t, front(t, p).URL, chunked+"Trailer: Authorization, X-A\n\n0\nAuthorization: b\nIf-Match: c\nX-A: d\n\n")
		}, map[Protocol]int{HTTP1: 200, H2C: 200}},
		{"method", h2(func(r *http.Request) { r.Method = "G,T" }), map[Protocol]int{HTTP1: 400, H2C: 400}},
		{"host", h2(func(r *http.Request) { r.Host = "a b" }), map[Protocol]int{HTTP1: 400, H2C: 400}},
		{"host in other letters", h2(func(r *http.Request) { r.Host = "\xffa" }), map[Protocol]int{HTTP1: 400, H2C: 400}},
		{"large headers", func(t *testing.T, p *Proxy) int {
			res, _ := get(t, front(t, p).URL, "X-Large", strings.Repeat("x", 200<<10))
			return res.StatusCode
		}, map[Protocol]int{HTTP1: 431, H2C: 431}},
	} {
		for proto, want := range tc.want {
			t.Run(fmt.Sprint(tc.name, " ", proto), func(t *testing.T) {
				p, inconclusive, ejected := judgedProxy(t, simple(cluster1("a", proto, addr(s))))
				got := tc.send(t, p)
				if want == 431 && proto == H2C && got == 502 {
					want = 502 // the upstream had not told its limit yet
				}
				if got != want {
					t.Errorf("status %d", got)
				}
				if got := <-inconclusive; !got && want != 200 && proto == H2C {
					t.Error("held against the upstream")
				}
				if ejected() {
					t.Error("the endpoint was ejected")
				}
			})
		}
	}
}

func TestOversized(t *testing.T) {
	many := http.Header{}
	for i := range 101 {
		many.Set(fmt.Sprint("X-", i), "")
	}
	for _, tc := range []struct {
		path string
		h    http.Header
		want bool
	}{
		{"/", http.Header{"A": {"b"}}, false},
		{"/", http.Header{"A": {strings.Repeat("b", 9<<10)}}, true},
		{"/" + strings.Repeat("a", 9<<10), nil, true},
		{"/", many, true},
	} {
		if got := oversized(&url.URL{Path: tc.path}, tc.h); got != tc.want {
			t.Errorf("%.20s, %d headers: %v", tc.path, len(tc.h), got)
		}
	}
}

// lateTrailer is a body whose server writes the trailers while the proxy makes
// other attempts.
type lateTrailer struct {
	trailer http.Header
	sent    bool
}

func (b *lateTrailer) Read(p []byte) (int, error) {
	if !b.sent {
		b.sent = true
		return copy(p, "x"), nil
	}
	for start := time.Now(); time.Since(start) < 300*time.Millisecond; {
		b.trailer["X-Sum"] = []string{"1"}
	}
	return 0, io.EOF
}

func (*lateTrailer) Close() error { return nil }

func TestRetryWhileTrailersArrive(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	cfg := simple(cluster1("a", H2C, addr(up)))
	cfg.Routes[0].Retry = &RetryPolicy{Attempts: 5, Backoff: 1}
	results := make(chan Result, 1)
	p := newProxy(t, Options{Observer: observer(results)}, cfg)
	r := httptest.NewRequest("PUT", "/", nil)
	r.Trailer = http.Header{"X-Sum": nil}
	r.Body, r.ContentLength = &lateTrailer{trailer: r.Trailer}, -1
	p.ServeHTTP(newRecorder(), r)
	if got := <-results; got.Retries == 0 {
		t.Errorf("no retry: %+v", got)
	}
}

// One that limits each write gives up on a client that read well before.
func TestUpstreamGivesUpOnPausedClient(t *testing.T) {
	t.Parallel()
	up := backend(t, func(w http.ResponseWriter, _ *http.Request) {
		rc := http.NewResponseController(w)
		for {
			_ = rc.SetWriteDeadline(time.Now().Add(stallTime * 3 / 2))
			if _, err := w.Write(make([]byte, 1<<20)); err != nil {
				panic(http.ErrAbortHandler)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	for _, proto := range []Protocol{HTTP1, H2C} {
		t.Run(fmt.Sprint(proto), func(t *testing.T) {
			t.Parallel()
			url, inconclusive, ejected := judged(t, simple(cluster1("a", proto, addr(up))))
			res, err := client(t, H2C).Do(request(t, "GET", url, nil))
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			for start := time.Now(); time.Since(start) < 4*stallTime; {
				if _, err := io.CopyN(io.Discard, res.Body, 1<<20); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(stallTime * 5 / 2)
			_, _ = io.Copy(io.Discard, res.Body)
			if !<-inconclusive || ejected() {
				t.Error("held against the endpoint")
			}
		})
	}
}

// An upstream that gives up on a client that sends nothing did not fail.
func TestUpstreamGivesUpOnClient(t *testing.T) {
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/broken" {
			panic(http.ErrAbortHandler)
		}
		if r.URL.Path == "/download" {
			for {
				if _, err := w.Write(make([]byte, 1<<20)); err != nil {
					panic(http.ErrAbortHandler)
				}
			}
		}
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			if r.URL.Path == "/500" {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			panic(http.ErrAbortHandler)
		}
	}))
	s.Config.Protocols = protocols(HTTP1, H2C)
	s.Config.ReadTimeout = stallTime * 5 / 4
	s.Config.WriteTimeout = stallTime * 3 / 2
	s.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	s.Start()
	t.Cleanup(s.Close)
	for _, path := range []string{"/", "/500", "/download", "/broken"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			url, inconclusive, ejected := judged(t, simple(cluster1("a", H2C, addr(s))))
			body, send := io.Pipe()
			defer send.Close()
			go func() { _, _ = send.Write([]byte("x")) }()
			res, err := client(t, H2C).Do(request(t, "POST", url+path, body))
			if err != nil {
				t.Fatal(err)
			}
			if path == "/download" {
				time.Sleep(2 * stallTime)
				_, _ = io.Copy(io.Discard, res.Body)
			}
			got, client := <-inconclusive, path != "/broken"
			res.Body.Close()
			if got != client || ejected() == client {
				t.Errorf("status %d, inconclusive = %v, ejected = %v", res.StatusCode, got, ejected())
			}
		})
	}
}

// The upstream gets the trailers that the client announced, except for those
// that are for a proxy to say.
func TestRequestTrailers(t *testing.T) {
	got := make(chan http.Header, 1)
	up := backend(t, func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		got <- r.Trailer
	})
	for _, proto := range []Protocol{HTTP1, H2C} {
		cfg := simple(cluster1("a", proto, addr(up)))
		cfg.Routes[0].RequestHeaders = HeaderRules{Set: map[string]string{"X-User": "u"}}
		url := front(t, newProxy(t, Options{}, cfg)).URL
		if code := raw(t, url, "POST / HTTP/1.1\nHost: a\nConnection: close\nTransfer-Encoding: chunked\n"+
			"Trailer: X-Sum, X-Real-Ip, X_User\n\n1\nx\n0\nX-Sum: 1\nX-Real-Ip: 9.9.9.9\nX_User: other\nX-Late: 2\n\n"); code != 200 {
			t.Error(code)
		}
		if h := <-got; h.Get("X-Sum") != "1" || h.Get("X-Real-Ip")+h.Get("X_User")+h.Get("X-Late") != "" {
			t.Errorf("%v: %v", proto, h)
		}
	}
}

func TestOutcomeOverflow(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	up := backend(t, func(http.ResponseWriter, *http.Request) { started <- struct{}{}; <-release })
	cfg := simple(cluster1("a", HTTP1, addr(up)))
	cfg.Clusters[0].MaxRequests = 1
	url, inconclusive, _ := judged(t, cfg)
	go func() {
		if res, err := http.Get(url); err == nil {
			res.Body.Close()
		}
	}()
	<-started
	if res, _ := get(t, url); res.StatusCode != http.StatusServiceUnavailable {
		t.Error(res.StatusCode)
	}
	if !<-inconclusive {
		t.Error("a refusal for max_requests counts against the upstream")
	}
	close(release)
	<-inconclusive
}

// The deadline of a call that a handler makes is not the client's.
func TestOutcomeInternalRoute(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hang" {
			<-r.Context().Done()
			return
		}
		grpcReply(w, "", 4)
	})
	cfg := simple(cluster1("a", H2C, addr(up)))
	cfg.Routes[0].Internal = true
	p := newProxy(t, Options{}, cfg)
	for _, path := range []string{"/hang", "/4"} {
		r := grpcRequest(t, "http://a"+path, nil)
		r.Header.Set("Grpc-Timeout", "50m")
		ctx, o := WithOutcome(r.Context())
		w := newRecorder()
		p.ServeRoute(w, r.WithContext(ctx), "all")
		if w.Header().Get("Grpc-Status") != "4" || o.Inconclusive() {
			t.Errorf("%s: %v, inconclusive = %v", path, w.Header(), o.Inconclusive())
		}
	}
}
