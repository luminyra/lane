package lane

import (
	"context"
	"io"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/disc"
)

func TestHealthChecks(t *testing.T) {
	var serving atomic.Int32
	serving.Store(1)
	grpcUp := backend(t, healthServer(func() byte { return byte(serving.Load()) }))
	var httpStatus atomic.Int32
	httpStatus.Store(200)
	httpUp := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			if r.Host != "health.test" {
				w.WriteHeader(400)
				return
			}
			w.WriteHeader(int(httpStatus.Load()))
			return
		}
		io.WriteString(w, "app")
	})
	check := HealthCheck{Interval: 5 * time.Millisecond, UnhealthyThreshold: 2, HealthyThreshold: 2}
	grpcCheck, httpCheck := check, check
	grpcCheck.Type, grpcCheck.Service = GRPCCheck, "svc"
	httpCheck.Host = "health.test"
	g := cluster1("g", H2C, addr(grpcUp))
	g.HealthCheck = &grpcCheck
	h := cluster1("h", HTTP1, addr(httpUp))
	h.HealthCheck = &httpCheck
	p := newProxy(t, Options{}, Config{Clusters: []Cluster{g, h}, Routes: []Route{
		{Name: "g", Cluster: "g", Match: Match{Prefix: "/g"}},
		{Name: "h", Cluster: "h", Match: Match{Prefix: "/h"}},
	}})
	s := front(t, p)
	healthy := func(i int) bool { return p.Status().Clusters[i].Endpoints[0].Healthy }
	code := func(path string) int {
		res, _ := get(t, s.URL+path)
		return res.StatusCode
	}
	if code("/g") != 200 || code("/h") != 200 {
		t.Fatal("new endpoints are healthy")
	}
	serving.Store(2)
	httpStatus.Store(500)
	eventually(t, "unhealthy", func() bool { return !healthy(0) && !healthy(1) })
	if code("/g") != 503 || code("/h") != 503 {
		t.Error("no healthy upstream should be 503")
	}
	res, _ := do(t, client(t, H2C), grpcRequest(t, s.URL+"/g", nil))
	if grpcStatus(res) != "14" {
		t.Error(res.Header)
	}
	// Health survives a reload that changes the cluster.
	h.MaxRequests = 100
	if err := p.Apply(Config{Clusters: []Cluster{g, h}, Routes: []Route{
		{Name: "g", Cluster: "g", Match: Match{Prefix: "/g"}},
		{Name: "h", Cluster: "h", Match: Match{Prefix: "/h"}},
	}}); err != nil {
		t.Fatal(err)
	}
	if healthy(1) {
		t.Error("health was forgotten")
	}
	serving.Store(1)
	httpStatus.Store(204)
	eventually(t, "healthy", func() bool { return healthy(0) && healthy(1) })
	if code("/g") != 200 || code("/h") != 200 {
		t.Error("recovered")
	}
}

func TestHealthCheckFailures(t *testing.T) {
	reply := func(msg string, status int, headers ...string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) { grpcReply(w, msg, status) }
	}
	for name, h := range map[string]http.HandlerFunc{
		"status":     reply("", 12),
		"no message": reply("", 0),
		"truncated":  reply("\x08", 0),
		"unknown":    reply("\x08\x00", 0),
		"http":       func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) },
		"cut": func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte("x"))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		},
		"slow": func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
	} {
		up := backend(t, h)
		c := cluster1("a", H2C, addr(up))
		c.HealthCheck = &HealthCheck{Type: GRPCCheck, Timeout: 100 * time.Millisecond}
		p := newProxy(t, Options{}, simple(c))
		eventually(t, name, func() bool { return !p.Status().Clusters[0].Endpoints[0].Healthy })
	}
}

func TestHealthResponse(t *testing.T) {
	for msg, want := range map[string]int{
		"":         0,
		"\x08\x01": 1,
		// Unknown fields of every wire type are skipped.
		"\x10\x05\x19\x00\x00\x00\x00\x00\x00\x00\x00\x22\x02hi\x2d\x00\x00\x00\x00\x08\x01": 1,
		"\x08": -1, "\x80": -1, "\x22\x05a": -1, "\x22": -1, "\x19\x00": -1, "\x0b": -1,
	} {
		got, err := healthResponse(frame(msg))
		if (err != nil) != (want < 0) || err == nil && int(got) != want {
			t.Errorf("%q: %d %v", msg, got, err)
		}
	}
	if _, err := healthResponse([]byte("x")); err == nil {
		t.Error("short frame accepted")
	}
}

func TestOutlierEjection(t *testing.T) {
	var broken atomic.Bool
	broken.Store(true)
	bad := backend(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case !broken.Load():
		case isGRPC(r.Header) && r.URL.Path == "/late":
			grpcReply(w, "m", 14)
		case isGRPC(r.Header):
			grpcReply(w, "", 13)
		default:
			w.WriteHeader(500)
		}
	})
	good := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if isGRPC(r.Header) {
			grpcReply(w, "m", 0)
		}
	})
	for _, mode := range []string{"http", "/early", "/late"} {
		broken.Store(true)
		c := cluster1("a", H2C, addr(bad), addr(good))
		c.Outlier = &Outlier{ConsecutiveFailures: 2, BaseEjection: 200 * time.Millisecond, MaxEjectedFraction: 0.5}
		p := newProxy(t, Options{}, simple(c))
		s := front(t, p)
		call := func() {
			if mode == "http" {
				get(t, s.URL)
				return
			}
			do(t, client(t, H2C), grpcRequest(t, s.URL+mode, nil))
		}
		ejected := func() bool {
			return slices.ContainsFunc(p.Status().Clusters[0].Endpoints, func(e EndpointStatus) bool {
				return e.Address == addr(bad) && e.Ejected
			})
		}
		for range 4 {
			call()
		}
		if !ejected() {
			t.Fatal(mode, "not ejected", p.Status())
		}
		for range 4 {
			call()
			if got := p.clusterNow("a").pick(0, false, nil).addr; got != addr(good) {
				t.Fatal(mode, "picked an ejected endpoint")
			}
		}
		broken.Store(false)
		eventually(t, "return", func() bool {
			return p.clusterNow("a").pick(0, false, nil).addr == addr(bad)
		})
		if ejected() {
			t.Error("still ejected")
		}
	}
}

func (p *Proxy) clusterNow(name string) *cluster { return p.current.Load().clusters[name] }

func TestMaxRequests(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	up := backend(t, func(w http.ResponseWriter, r *http.Request) { started <- struct{}{}; <-release })
	c := cluster1("a", HTTP1, addr(up))
	c.MaxRequests = 1
	c.LoadBalancing.Policy = PeakEWMA
	p := newProxy(t, Options{}, simple(c))
	s := front(t, p)
	done := make(chan struct{})
	go func() {
		defer close(done)
		res, err := http.Get(s.URL)
		if err == nil {
			res.Body.Close()
		}
	}()
	<-started
	res, body := get(t, s.URL)
	if res.StatusCode != 503 {
		t.Error(res.StatusCode, body)
	}
	st := p.Status().Clusters[0]
	if st.Inflight != 1 || st.Endpoints[0].Inflight != 1 || st.Policy != PeakEWMA || st.Protocol != HTTP1 {
		t.Errorf("%+v", st)
	}
	release <- struct{}{}
	<-done
	eventually(t, "idle", func() bool { return p.Status().Clusters[0].Inflight == 0 })
	if p.Status().Clusters[0].Endpoints[0].Latency <= 0 {
		t.Error("no latency")
	}
}

func named(t testing.TB, name string) string {
	return addr(backend(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, name) }))
}

func TestHashing(t *testing.T) {
	a, b, c := named(t, "a"), named(t, "b"), named(t, "c")
	for _, lb := range []LoadBalancing{
		{Policy: RingHash, HashHeader: "x-user"},
		{Policy: RingHash, HashCookie: "sid"},
		{Policy: RingHash, HashClientIP: true},
	} {
		cl := cluster1("a", HTTP1, a, b, c)
		cl.LoadBalancing = lb
		s := front(t, newProxy(t, Options{}, simple(cl)))
		seen := map[string]bool{}
		for range 8 {
			_, body := get(t, s.URL, "X-User", "u1", "Cookie", "sid=abc")
			seen[body] = true
		}
		if len(seen) != 1 {
			t.Errorf("%+v: not sticky: %v", lb, seen)
		}
		if _, body := get(t, s.URL); body == "" {
			t.Error("no key")
		}
	}
}

func TestSplit(t *testing.T) {
	a, b := named(t, "a"), named(t, "b")
	s := front(t, newProxy(t, Options{}, Config{
		Clusters: []Cluster{cluster1("a", HTTP1, a), cluster1("b", HTTP1, b), cluster1("never", HTTP1, a)},
		Routes:   []Route{{Name: "r", Split: []WeightedCluster{{"a", 3}, {"never", 0}, {"b", 1}}}},
	}))
	got := map[string]int{}
	c := client(t, HTTP1)
	for range 400 {
		_, body := do(t, c, request(t, "GET", s.URL, nil))
		got[body]++
	}
	if got["a"] < 250 || got["b"] < 60 {
		t.Error(got)
	}
}

func TestDiscovery(t *testing.T) {
	a, b := named(t, "a"), named(t, "b")
	dir := disc.NewStatic(disc.Instance{Addr: a, Service: "users"})
	dir.Set("users", disc.Instance{Addr: a, Zone: "z1", Weight: 2}, disc.Instance{Addr: a}, disc.Instance{})
	c := Cluster{Name: "a", Discovery: &Discovery{Discoverer: "static", Service: "users"},
		Outlier: &Outlier{}, HealthCheck: &HealthCheck{}}
	opts := Options{Discoverers: map[string]disc.Discoverer{"static": dir}}
	p := newProxy(t, opts, simple(c))
	s := front(t, p)
	// Apply waited for the first snapshot.
	if res, body := get(t, s.URL); body != "a" {
		t.Fatal(res.Status, body)
	}
	if e := p.Status().Clusters[0].Endpoints; len(e) != 1 || e[0].Zone != "z1" || e[0].Weight != 2 {
		t.Errorf("%+v", e)
	}
	dir.Set("users", disc.Instance{Addr: b})
	eventually(t, "new endpoint", func() bool { _, body := get(t, s.URL); return body == "b" })
	// A changed cluster with the same source keeps its endpoints while the
	// new watch starts.
	c.MaxRequests = 5
	if err := p.Apply(simple(c)); err != nil {
		t.Fatal(err)
	}
	if _, body := get(t, s.URL); body != "b" {
		t.Error(body)
	}
	dir.Set("users")
	eventually(t, "no endpoints", func() bool { res, _ := get(t, s.URL); return res.StatusCode == 503 })
}

// silent never publishes anything.
type silent struct{}

func (silent) Watch(ctx context.Context, _ string, _ func([]disc.Instance)) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestDiscoveryWait(t *testing.T) {
	c := Cluster{Name: "a", Discovery: &Discovery{Discoverer: "s", Service: "x"}}
	for _, wait := range []time.Duration{20 * time.Millisecond, -1} {
		start := time.Now()
		p := newProxy(t, Options{DiscoveryWait: wait, Discoverers: map[string]disc.Discoverer{"s": silent{}}}, simple(c))
		if d := time.Since(start); d > time.Second || d < wait {
			t.Error(wait, d)
		}
		if res, _ := get(t, front(t, p).URL); res.StatusCode != 503 {
			t.Error(res.Status)
		}
		p.Close()
		p.clusterGone(t)
	}
}

func (p *Proxy) clusterGone(t *testing.T) {
	t.Helper()
	if len(p.Status().Clusters) != 0 {
		t.Error("clusters remain after Close")
	}
}

func TestReloadKeepsUnchangedClusters(t *testing.T) {
	a, b := named(t, "a"), named(t, "b")
	c := cluster1("a", HTTP1, a)
	p := newProxy(t, Options{}, simple(c))
	first := p.clusterNow("a")
	cfg := simple(c)
	cfg.Routes[0].Match.Prefix = "/x"
	cfg.Clusters = append(cfg.Clusters, cluster1("b", HTTP1, b))
	if err := p.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	if p.clusterNow("a") != first {
		t.Error("an unchanged cluster was rebuilt")
	}
	// The caller's slices are not shared with the proxy.
	cfg.Clusters[0].Endpoints[0].Address = b
	if first.cfg.Endpoints[0].Address != a {
		t.Error("config was not copied")
	}
	if err := p.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	if p.clusterNow("a") == first || !first.retired.Load() {
		t.Error("a changed cluster was kept")
	}
}

func TestReloadInFlight(t *testing.T) {
	release := make(chan struct{})
	old := backend(t, func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		<-release
		io.WriteString(w, "old")
	})
	p := newProxy(t, Options{}, simple(cluster1("a", HTTP1, addr(old))))
	s := front(t, p)
	res, err := client(t, HTTP1).Get(s.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if err := p.Apply(simple(cluster1("a", HTTP1, named(t, "new")))); err != nil {
		t.Fatal(err)
	}
	if _, body := get(t, s.URL); body != "new" {
		t.Error(body)
	}
	close(release)
	if body, err := io.ReadAll(res.Body); string(body) != "old" || err != nil {
		t.Error(string(body), err)
	}
}

func TestReloadUnderLoad(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if isGRPC(r.Header) {
			grpcEcho(w, r)
			return
		}
		io.WriteString(w, "ok")
	})
	alias := strings.Replace(addr(up), "127.0.0.1", "localhost", 1)
	runtime.GC()
	before := runtime.NumGoroutine()
	dir := disc.NewStatic()
	dir.Set("s", disc.Instance{Addr: addr(up)})
	p := New(Options{Logger: quiet, Discoverers: map[string]disc.Discoverer{"s": dir}})
	config := func(i int) Config {
		a := cluster1("a", H2C, addr(up), alias)
		a.LoadBalancing.Policy = []Policy{RoundRobin, LeastRequest, PeakEWMA}[i%3]
		a.HealthCheck = &HealthCheck{Interval: time.Millisecond}
		a.Outlier = &Outlier{}
		cfg := simple(a)
		if i%2 == 0 {
			b := Cluster{Name: "b", Protocol: H2C, Discovery: &Discovery{Discoverer: "s", Service: "s"}}
			cfg.Clusters = append(cfg.Clusters, b)
			cfg.Routes = []Route{{Name: "split", Split: []WeightedCluster{{"a", 1}, {"b", 1}}, Retry: &RetryPolicy{}}}
		}
		return cfg
	}
	if err := p.Apply(config(0)); err != nil {
		t.Fatal(err)
	}
	s := front(t, p)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var served, failed atomic.Int64
	h1, h2 := client(t, HTTP1), client(t, H2C)
	for i := range 8 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if i%2 == 0 {
					res, err := h1.Get(s.URL)
					if err != nil || res.StatusCode != 200 {
						failed.Add(1)
					}
					if err == nil {
						io.Copy(io.Discard, res.Body)
						res.Body.Close()
					}
				} else {
					res, err := h2.Do(grpcRequest(t, s.URL, strings.NewReader(string(frame("x")))))
					if err != nil {
						failed.Add(1)
						continue
					}
					io.Copy(io.Discard, res.Body)
					res.Body.Close()
					if grpcStatus(res) != "0" {
						failed.Add(1)
					}
				}
				served.Add(1)
			}
		})
	}
	for i := 1; i < 60; i++ {
		if err := p.Apply(config(i)); err != nil {
			t.Error(err)
		}
		p.Status()
		time.Sleep(3 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if failed.Load() != 0 {
		t.Errorf("%d of %d requests failed during reloads", failed.Load(), served.Load())
	}
	s.Close()
	p.Close()
	h1.CloseIdleConnections()
	h2.CloseIdleConnections()
	up.CloseClientConnections()
	eventually(t, "goroutines to stop", func() bool {
		if n := runtime.NumGoroutine(); n > before+3 {
			return false
		}
		return true
	})
}

func TestObserverAndWrap(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })
	results := make(chan Result, 1)
	cfg := simple(cluster1("a", HTTP1, addr(up)))
	cfg.Routes[0].Name, cfg.Routes[0].Match.Prefix = "secured", "/s"
	cfg.Routes[0].Plugins = map[string]any{"key": "secret"}
	p := newProxy(t, Options{Observer: observer(results), Wrap: func(r Route, next http.Handler) (http.Handler, error) {
		key := r.Plugins["key"].(string)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Header.Get("Key") != key {
				w.Write([]byte("who?"))
				w.(http.Flusher).Flush()
				return
			}
			next.ServeHTTP(w, req)
		}), nil
	}}, cfg)
	s := front(t, p)
	get(t, s.URL+"/s")
	if r := <-results; r.Route != "secured" || r.Cluster != "" || r.Status != 200 {
		t.Errorf("rejected by middleware: %+v", r)
	}
	get(t, s.URL+"/s", "Key", "secret")
	if r := <-results; r.Cluster != "a" || r.Endpoint != addr(up) || r.Duration <= 0 || r.GRPCStatus != -1 {
		t.Errorf("%+v", r)
	}
	get(t, s.URL+"/none")
	if r := <-results; r.Route != "" || r.Error != NoRoute || r.Status != 404 {
		t.Errorf("%+v", r)
	}
	// An observer may decline a request.
	p = newProxy(t, Options{Observer: declining{}}, cfg)
	if res, _ := get(t, front(t, p).URL+"/s"); res.StatusCode != 200 {
		t.Error(res.Status)
	}
}

type declining struct{}

func (declining) Observe(*http.Request, string) func(Result) { return nil }

func TestErrorKindNames(t *testing.T) {
	seen := map[string]bool{}
	for k := range errorKinds {
		seen[k.String()] = true
	}
	if len(seen) != int(errorKinds) || NoError.String() != "" || ErrorKind(200).String() != "_OTHER" {
		t.Error(seen)
	}
	if errNoRoute.Error() == "" {
		t.Error("empty")
	}
}
