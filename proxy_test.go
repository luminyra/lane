package lane

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"net/textproto"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestForwardingHeaders(t *testing.T) {
	seen := make(chan *http.Request, 1)
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Clone(context.Background())
		w.Header().Set("Connection", "X-Secret")
		w.Header().Set("X-Secret", "1")
		w.Header().Set("Keep-Alive", "timeout=5")
		w.Header().Set("X-Drop", "1")
		w.Header().Set("Server", "old")
		w.Header().Add("Set-Cookie", "a=1")
		w.WriteHeader(http.StatusTeapot)
		io.WriteString(w, "body")
	})
	cfg := simple(cluster1("a", HTTP1, addr(up)))
	cfg.Routes[0].RequestHeaders = HeaderRules{
		Set: map[string]string{"x-set": "s"}, Add: map[string]string{"X-Add": "2"}, Remove: []string{"x-remove"},
	}
	cfg.Routes[0].ResponseHeaders = HeaderRules{Set: map[string]string{"Server": "lane"}, Remove: []string{"X-Drop"}}
	p := newProxy(t, Options{}, cfg)
	s := front(t, p)

	res, body := get(t, s.URL+"/x%2Fy?q=1;2", "Connection", "X-Hop", "X-Hop", "1", "X-Add", "1", "X-Set", "old",
		"X-Remove", "1", "X-Forwarded-For", "6.6.6.6", "X-Real-Ip", "6.6.6.6", "Forwarded", "for=6.6.6.6",
		"Proxy-Authorization", "x", "Te", "gzip", "User-Agent", "")
	if res.StatusCode != http.StatusTeapot || body != "body" {
		t.Fatal(res.StatusCode, body)
	}
	for _, h := range []string{"X-Secret", "Keep-Alive", "X-Drop", "Content-Type-Missing"} {
		if res.Header.Get(h) != "" {
			t.Errorf("response header %s passed", h)
		}
	}
	if res.Header.Get("Server") != "lane" || res.Header.Get("Set-Cookie") != "a=1" {
		t.Error(res.Header)
	}
	r := <-seen
	for name, want := range map[string]string{
		"X-Hop": "", "X-Set": "s", "X-Remove": "", "Forwarded": "", "X-Real-Ip": "", "Proxy-Authorization": "",
		"Te": "", "Connection": "", "User-Agent": "", "Accept-Encoding": "",
		"X-Forwarded-For": "127.0.0.1", "X-Forwarded-Proto": "http", "X-Forwarded-Host": strings.TrimPrefix(s.URL, "http://"),
	} {
		if got := r.Header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if !slices.Equal(r.Header["X-Add"], []string{"1", "2"}) {
		t.Error(r.Header["X-Add"])
	}
	if r.Host != strings.TrimPrefix(s.URL, "http://") || r.URL.EscapedPath() != "/x%2Fy" || r.URL.RawQuery != "q=1;2" {
		t.Error(r.Host, r.URL)
	}
}

func TestTrustedProxy(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.Header.Get("X-Forwarded-For"), "|", r.Header.Get("X-Forwarded-Proto"), "|", r.Header.Get("X-Forwarded-Host"))
	})
	p := newProxy(t, Options{TrustedProxies: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}},
		simple(cluster1("a", HTTP1, addr(up))))
	_, body := get(t, front(t, p).URL, "X-Forwarded-For", "1.2.3.4", "X-Forwarded-For", "5.6.7.8",
		"X-Forwarded-Proto", "https", "X-Forwarded-Host", "public.test")
	if body != "1.2.3.4, 5.6.7.8, 127.0.0.1|https|public.test" {
		t.Error(body)
	}
}

func TestUntrustedClientHeaders(t *testing.T) {
	spoofed := []string{"X-Forwarded-Prefix", "X-Forwarded-Port", "X-Forwarded-Ssl", "X-Forwarded-Client-Cert",
		"True-Client-Ip", "Cf-Connecting-Ip", "X-Real-Ip", "Forwarded", "X_forwarded_for", "X_Real_Ip", "X-Forwarded_Proto"}
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		for _, h := range spoofed {
			if v := r.Header.Get(h); v != "" {
				fmt.Fprintf(w, "%s=%s ", h, v)
			}
		}
		fmt.Fprint(w, r.Header.Get("X-Keep"))
	})
	p := newProxy(t, Options{}, simple(cluster1("a", HTTP1, addr(up))))
	headers := []string{"X-Keep", "kept"}
	for _, h := range spoofed {
		headers = append(headers, h, "6.6.6.6")
	}
	if _, body := get(t, front(t, p).URL, headers...); body != "kept" {
		t.Error(body)
	}
}

func TestClientIPAndCookie(t *testing.T) {
	trustedNets := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	for _, tc := range []struct{ remote, xff, want string }{
		{"1.1.1.1:5", "2.2.2.2", "1.1.1.1"},
		{"10.0.0.1:5", "2.2.2.2, 10.0.0.2", "2.2.2.2"},
		{"10.0.0.1:5", "junk, 10.0.0.2", "10.0.0.2"},
		{"10.0.0.1:5", "10.0.0.3", "10.0.0.3"},
		{"10.0.0.1:5", "", "10.0.0.1"},
		{"[::1]:5", "", "::1"},
		{"@", "", "@"},
	} {
		r := &http.Request{RemoteAddr: tc.remote, Header: http.Header{}}
		if tc.xff != "" {
			r.Header.Set("X-Forwarded-For", tc.xff)
		}
		if got := clientIP(r, trustedNets); got != tc.want {
			t.Errorf("%v: %q", tc, got)
		}
	}
	h := http.Header{"Cookie": {"a=1; sid=xyz", "b=2"}}
	for name, want := range map[string]string{"sid": "xyz", "b": "2", "none": ""} {
		if got, _ := cookieValue(h, name); got != want {
			t.Error(name, got)
		}
	}
}

func TestRewrite(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.Host, " ", r.URL.EscapedPath())
	})
	route := func(name string, m Match, rw Rewrite) Route {
		return Route{Name: name, Match: m, Rewrite: rw, Cluster: "a"}
	}
	p := newProxy(t, Options{}, Config{Clusters: []Cluster{cluster1("a", HTTP1, addr(up))}, Routes: []Route{
		route("strip", Match{Prefix: "/api/"}, Rewrite{Prefix: "/", Host: "svc.internal"}),
		route("move", Match{Prefix: "/old/{v}"}, Rewrite{Prefix: "/new/", EndpointHost: true}),
		route("exact", Match{Path: "/a/{id}"}, Rewrite{Prefix: "/b"}),
		route("all", Match{}, Rewrite{Prefix: "/base"}),
	}})
	s := front(t, p)
	for in, want := range map[string]string{
		"/api":          "svc.internal /",
		"/api/":         "svc.internal /",
		"/api/x/y":      "svc.internal /x/y",
		"/api/a%20b":    "svc.internal /a%20b",
		"/api/x%2Fy":    "svc.internal /x/y", // the escaped slash cannot survive a rewrite
		"/api/x%3Fy":    "svc.internal /x%3Fy",
		"/old/1/thing":  addr(up) + " /new/thing",
		"/old/1":        addr(up) + " /new/",
		"/a/7":          "/b",
		"/other/things": "/base/other/things",
		"/":             "/base/",
	} {
		_, got := get(t, s.URL+in)
		if !strings.HasSuffix(got, want) {
			t.Errorf("%s: got %q, want %q", in, got, want)
		}
	}
}

func TestProtocols(t *testing.T) {
	echo := func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Trailer", "X-Announced")
		w.Header().Set("X-Proto", r.Proto)
		if r.TLS != nil {
			w.Header().Set("X-Sni", r.TLS.ServerName)
		}
		w.Write(body)
		w.Header().Set("X-Announced", "a:"+r.Trailer.Get("X-Sum"))
		w.Header().Set(http.TrailerPrefix+"X-Late", "l")
	}
	plain := backend(t, echo)
	secure, tlsConfig := tlsBackend(t, echo)
	secureCluster := cluster1("tls", H2, addr(secure))
	secureCluster.ServerName = "example.com"
	https1 := cluster1("https1", HTTP1, addr(secure))
	cfg := Config{
		Clusters: []Cluster{cluster1("h1", HTTP1, addr(plain)), cluster1("h2c", H2C, addr(plain)), secureCluster, https1},
	}
	for _, name := range []string{"h1", "h2c", "tls", "https1"} {
		cfg.Routes = append(cfg.Routes, Route{Name: name, Cluster: name, Match: Match{Prefix: "/" + name}})
	}
	p := newProxy(t, Options{TLS: map[string]*tls.Config{"tls": tlsConfig, "https1": tlsConfig}}, cfg)
	plainFront := front(t, p)
	tlsFront, frontTLS := tlsBackend(t, p.ServeHTTP)
	h2Client := &http.Client{Transport: &http.Transport{TLSClientConfig: frontTLS, ForceAttemptHTTP2: true}}

	want := map[string]string{"h1": "HTTP/1.1", "h2c": "HTTP/2.0", "tls": "HTTP/2.0", "https1": "HTTP/1.1"}
	for name, proto := range want {
		for front, c := range map[string]*http.Client{plainFront.URL: client(t, HTTP1), plainFront.URL + "/.": client(t, H2C), tlsFront.URL: h2Client} {
			front = strings.TrimSuffix(front, "/.")
			req := request(t, "POST", front+"/"+name, io.NopCloser(strings.NewReader("hello")))
			req.Trailer = http.Header{"X-Sum": {"5"}}
			res, body := do(t, c, req)
			if body != "hello" || res.Header.Get("X-Proto") != proto {
				t.Errorf("%s: %q over %s", name, body, res.Header.Get("X-Proto"))
			}
			if res.Trailer.Get("X-Announced") != "a:5" || res.Trailer.Get("X-Late") != "l" {
				t.Errorf("%s from %s: trailers %v", name, req.Proto, res.Trailer)
			}
			if name == "tls" && res.Header.Get("X-Sni") != "example.com" {
				t.Error("sni", res.Header.Get("X-Sni"))
			}
		}
	}
}

func TestContentTypeNotGuessed(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header()["Content-Type"] = nil
		io.WriteString(w, "<html>")
	})
	res, _ := get(t, front(t, newProxy(t, Options{}, simple(cluster1("a", HTTP1, addr(up))))).URL)
	if v, ok := res.Header["Content-Type"]; ok {
		t.Error("content type guessed:", v)
	}
}

func TestRefusals(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {})
	cfg := Config{Clusters: []Cluster{cluster1("a", HTTP1, addr(up))},
		Routes: []Route{{Name: "a", Cluster: "a", Match: Match{Prefix: "/a"}}}}
	p := New(Options{Logger: quiet})
	defer p.Close()
	s := front(t, p)
	res, body := get(t, s.URL+"/a")
	if res.StatusCode != 503 || res.Header.Get("Content-Type") != "application/problem+json" {
		t.Error("unready:", res.StatusCode, body)
	}
	if err := p.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int{"/a": 200, "/b": 404, "/a//b": 400, "/a/%2e%2e/b": 400} {
		if res, body := get(t, s.URL+path); res.StatusCode != want {
			t.Errorf("%s: %d %s", path, res.StatusCode, body)
		}
	}
	res, body = do(t, client(t, H2C), grpcRequest(t, s.URL+"/b/M", nil))
	if res.StatusCode != 200 || grpcStatus(res) != "12" || body != "" || res.Header.Get("Grpc-Message") == "" {
		t.Error("gRPC no route:", res.StatusCode, res.Header)
	}
	w := newRecorder()
	p.ServeHTTP(w, request(t, "CONNECT", "http://x/a", nil))
	if w.Code != 405 {
		t.Error("CONNECT", w.Code)
	}
}

func TestEarlyHints(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Link", "</a.css>; rel=preload")
		w.WriteHeader(http.StatusEarlyHints)
		w.Header().Del("Link")
		io.WriteString(w, "done")
	})
	p := newProxy(t, Options{Wrap: func(_ Route, next http.Handler) (http.Handler, error) {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Outer", "1")
			next.ServeHTTP(w, r)
		}), nil
	}}, simple(cluster1("a", HTTP1, addr(up))))
	var hints []string
	var mu sync.Mutex
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		Got1xxResponse: func(code int, h textproto.MIMEHeader) error {
			mu.Lock()
			defer mu.Unlock()
			hints = append(hints, fmt.Sprint(code, h.Get("Link")))
			return nil
		},
	})
	req := request(t, "GET", front(t, p).URL, nil).WithContext(ctx)
	res, body := do(t, client(t, HTTP1), req)
	if body != "done" || res.Header.Get("X-Outer") != "1" || res.Header.Get("Link") != "" {
		t.Error(body, res.Header)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(hints) != 1 || hints[0] != "103</a.css>; rel=preload" {
		t.Error(hints)
	}
}

func TestExpectContinue(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) { io.Copy(w, r.Body) })
	s := front(t, newProxy(t, Options{}, simple(cluster1("a", HTTP1, addr(up)))))
	res, body := get(t, s.URL, "Expect", "100-continue")
	if res.StatusCode != 200 || body != "" {
		t.Error(res.StatusCode, body)
	}
	res, body = do(t, client(t, HTTP1), request(t, "PUT", s.URL, strings.NewReader("data"), "Expect", "100-continue"))
	if res.StatusCode != 200 || body != "data" {
		t.Error(res.StatusCode, body)
	}
}

func TestStreaming(t *testing.T) {
	step := make(chan struct{})
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.(http.Flusher).Flush()
		for i := range 2 {
			<-step
			fmt.Fprintf(w, "data: %d\n", i)
			w.(http.Flusher).Flush()
		}
	})
	for _, proto := range []Protocol{HTTP1, H2C} {
		cfg := simple(cluster1("a", proto, addr(up)))
		// Neither limit may cut a stream short.
		cfg.Routes[0].Timeout = 50 * time.Millisecond
		cfg.Routes[0].StreamTimeout = time.Minute
		s := front(t, newProxy(t, Options{}, cfg))
		res, err := client(t, proto).Do(request(t, "GET", s.URL, nil))
		if err != nil {
			t.Fatal(err)
		}
		lines := bufio.NewReader(res.Body)
		time.Sleep(100 * time.Millisecond)
		for i := range 2 {
			step <- struct{}{}
			line, err := lines.ReadString('\n')
			if err != nil || line != fmt.Sprintf("data: %d\n", i) {
				t.Fatal(proto, line, err)
			}
		}
		res.Body.Close()
	}
}

func TestClientCancel(t *testing.T) {
	started, cancelled := make(chan struct{}, 8), make(chan struct{}, 8)
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stream" {
			w.(http.Flusher).Flush()
		}
		started <- struct{}{}
		<-r.Context().Done()
		cancelled <- struct{}{}
	})
	for _, proto := range []Protocol{HTTP1, H2C} {
		results := make(chan Result, 4)
		cfg := simple(cluster1("a", proto, addr(up)))
		cfg.Clusters[0].Outlier = &Outlier{ConsecutiveFailures: 1}
		p := newProxy(t, Options{Observer: observer(results)}, cfg)
		s := front(t, p)
		for _, path := range []string{"/wait", "/stream"} {
			ctx, cancel := context.WithCancel(t.Context())
			req := request(t, "GET", s.URL+path, nil).WithContext(ctx)
			go func() {
				<-started
				time.Sleep(20 * time.Millisecond)
				cancel()
			}()
			if res, err := client(t, proto).Do(req); err == nil {
				io.Copy(io.Discard, res.Body)
				res.Body.Close()
			}
			<-cancelled
			if r := <-results; r.Error != Canceled {
				t.Error(proto, path, "error kind", r.Error)
			}
		}
		if p.Status().Clusters[0].Endpoints[0].Ejected {
			t.Error("a client's cancel ejected the endpoint")
		}
	}
}

func TestUpstreamCutShort(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if isGRPC(r.Header) {
			w.Header().Set("Content-Type", "application/grpc")
			w.Write(frame("one"))
		} else {
			io.WriteString(w, "partial")
		}
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	for _, proto := range []Protocol{HTTP1, H2C} {
		results := make(chan Result, 4)
		p := newProxy(t, Options{Observer: observer(results)}, simple(cluster1("a", proto, addr(up))))
		s := front(t, p)
		res, err := client(t, HTTP1).Do(request(t, "GET", s.URL, nil))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(res.Body); err == nil {
			t.Error(proto, "a truncated response looked complete")
		}
		res.Body.Close()
		if r := <-results; r.Error != Reset {
			t.Error(proto, r.Error)
		}
		if proto != H2C {
			continue
		}
		res, body := do(t, client(t, H2C), grpcRequest(t, s.URL, nil))
		if grpcStatus(res) != "14" || body != string(frame("one")) {
			t.Error("gRPC:", res.Trailer, body)
		}
		if r := <-results; r.GRPCStatus != 14 || r.Error != Reset {
			t.Errorf("%+v", r)
		}
	}
}

func TestFailures(t *testing.T) {
	garbage, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer garbage.Close()
	go func() {
		for {
			c, err := garbage.Accept()
			if err != nil {
				return
			}
			c.Read(make([]byte, 1024))
			io.WriteString(c, "nonsense\r\n\r\n")
			c.Close()
		}
	}()
	secure, _ := tlsBackend(t, func(w http.ResponseWriter, r *http.Request) {})
	untrusted := cluster1("a", HTTP1, addr(secure))
	untrusted.TLS = true
	hangup := backend(t, func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) })

	for _, tc := range []struct {
		name    string
		cluster Cluster
		status  int
		kind    ErrorKind
	}{
		{"refused", cluster1("a", HTTP1, deadAddr(t)), 502, Connect},
		{"untrusted", untrusted, 502, TLSError},
		{"garbage", cluster1("a", HTTP1, garbage.Addr().String()), 502, ProtocolError},
		{"hangup", cluster1("a", HTTP1, addr(hangup)), 502, Reset},
	} {
		results := make(chan Result, 1)
		p := newProxy(t, Options{Observer: observer(results)}, simple(tc.cluster))
		s := front(t, p)
		res, body := get(t, s.URL)
		if r := <-results; res.StatusCode != tc.status || r.Error != tc.kind || r.Status != tc.status {
			t.Errorf("%s: %d %s %s", tc.name, res.StatusCode, r.Error, body)
		}
		res, _ = do(t, client(t, H2C), grpcRequest(t, s.URL, nil))
		if r := <-results; grpcStatus(res) != "14" || r.GRPCStatus != 14 {
			t.Error(tc.name, "gRPC status", grpcStatus(res), r.GRPCStatus)
		}
	}
}

func TestBodyErrors(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) { io.Copy(io.Discard, r.Body) })
	p := newProxy(t, Options{Wrap: func(_ Route, next http.Handler) (http.Handler, error) {
		return http.MaxBytesHandler(next, 4), nil
	}}, simple(cluster1("a", HTTP1, addr(up))))
	res, body := do(t, client(t, HTTP1), request(t, "POST", front(t, p).URL, io.NopCloser(strings.NewReader("too long"))))
	if res.StatusCode != 413 {
		t.Error(res.StatusCode, body)
	}
	w := newRecorder()
	req := request(t, "POST", "http://x/", io.NopCloser(errReader{}))
	req.ContentLength = -1
	p.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Error(w.Code, w.Body)
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("broken client") }

// A backend that takes '_' for '-' cannot tell a client's X_Role from the
// X-Role that the route sets.
func TestHeaderRulesUnderscore(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) { _ = r.Header.Write(w) })
	cfg := simple(cluster1("a", HTTP1, addr(up)))
	cfg.Routes[0].RequestHeaders = HeaderRules{Set: map[string]string{"X-Role": "set"}, Remove: []string{"X-Internal", "X_own"}}
	req := request(t, "GET", front(t, newProxy(t, Options{}, cfg)).URL, nil)
	for _, name := range []string{"X_Role", "X_internal", "X_own", "X_other"} {
		req.Header[name] = []string{"client " + name}
	}
	_, body := do(t, client(t, HTTP1), req)
	if strings.Count(body, "client ") != 1 {
		t.Error(body)
	}
	contains(t, body, "client X_other")
	contains(t, body, "X-Role: set")
}
