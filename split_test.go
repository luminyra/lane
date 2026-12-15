package lane_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/luminyra/lane"
)

func TestSplitBy(t *testing.T) {
	var endpoints []string
	for _, name := range []string{"a", "b"} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, name) }))
		t.Cleanup(s.Close)
		endpoints = append(endpoints, s.Listener.Addr().String())
	}
	clusters := []lane.Cluster{
		{Name: "a", Endpoints: []lane.Endpoint{{Address: endpoints[0]}}},
		{Name: "b", Endpoints: []lane.Endpoint{{Address: endpoints[1]}}},
	}
	split := []lane.WeightedCluster{{Cluster: "a", Weight: 50}, {Cluster: "b", Weight: 50}}
	for name, c := range map[string]struct {
		by  lane.SplitKey
		set func(r *http.Request, user string)
	}{
		"header":  {lane.SplitKey{Header: "X-User"}, func(r *http.Request, u string) { r.Header.Set("X-User", u) }},
		"cookie":  {lane.SplitKey{Cookie: "user"}, func(r *http.Request, u string) { r.AddCookie(&http.Cookie{Name: "user", Value: u}) }},
		"address": {lane.SplitKey{ClientIP: true}, func(r *http.Request, u string) { r.RemoteAddr = "10.0.0." + u + ":1" }},
	} {
		t.Run(name, func(t *testing.T) {
			p := lane.New(lane.Options{Logger: slog.New(slog.DiscardHandler)})
			defer p.Close()
			err := p.Apply(lane.Config{Clusters: clusters, Routes: []lane.Route{{Name: "r", Split: split, SplitBy: &c.by}}})
			if err != nil {
				t.Fatal(err)
			}
			get := func(user string) string {
				r := httptest.NewRequest(http.MethodGet, "/", nil)
				if user != "" {
					c.set(r, user)
				}
				w := httptest.NewRecorder()
				p.ServeHTTP(w, r)
				return w.Body.String()
			}
			shares := map[string]int{}
			for i := range 64 {
				user := strconv.Itoa(i)
				first := get(user)
				shares[first]++
				for range 4 {
					if got := get(user); got != first {
						t.Fatalf("user %s moved from %s to %s", user, first, got)
					}
				}
			}
			if shares["a"] < 10 || shares["b"] < 10 {
				t.Errorf("shares = %v", shares)
			}
			if name != "address" && get("") == "" {
				t.Error("a request without the value was not served")
			}
		})
	}

	for name, route := range map[string]lane.Route{
		"no split": {Name: "r", Cluster: "a", SplitBy: &lane.SplitKey{ClientIP: true}},
		"two keys": {Name: "r", Split: split, SplitBy: &lane.SplitKey{ClientIP: true, Header: "X"}},
		"no key":   {Name: "r", Split: split, SplitBy: &lane.SplitKey{}},
	} {
		if err := (lane.Config{Clusters: clusters, Routes: []lane.Route{route}}).Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestWithCluster(t *testing.T) {
	var endpoints []string
	for _, name := range []string{"a", "b", "c"} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, name+" "+r.URL.Path)
		}))
		t.Cleanup(s.Close)
		endpoints = append(endpoints, s.Listener.Addr().String())
	}
	var results []lane.Result
	p := lane.New(lane.Options{
		Logger:   slog.New(slog.DiscardHandler),
		Observer: resultObserver(func(res lane.Result) { results = append(results, res) }),
		Wrap: func(route lane.Route, next http.Handler) (http.Handler, error) {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if c := r.Header.Get("X-Choose"); c != "" {
					r = r.WithContext(lane.WithCluster(r.Context(), c))
				}
				if route.Name == "outer" {
					// A handler that sends its own requests through an
					// internal route, as a transcoder does.
					p := route.Plugins["proxy"].(*lane.Proxy)
					p.ServeRoute(w, r, "inner")
					return
				}
				next.ServeHTTP(w, r)
			}), nil
		},
	})
	defer p.Close()
	err := p.Apply(lane.Config{
		Clusters: []lane.Cluster{
			{Name: "a", Endpoints: []lane.Endpoint{{Address: endpoints[0]}}},
			{Name: "b", Endpoints: []lane.Endpoint{{Address: endpoints[1]}}},
			{Name: "c", Endpoints: []lane.Endpoint{{Address: endpoints[2]}}},
		},
		Routes: []lane.Route{
			{Name: "split", Match: lane.Match{Prefix: "/split"}, Rewrite: lane.Rewrite{Prefix: "/v1"},
				Split: []lane.WeightedCluster{{Cluster: "a", Weight: 1}, {Cluster: "b", Weight: 1}}},
			{Name: "outer", Match: lane.Match{Prefix: "/outer"}, Cluster: "a", Plugins: map[string]any{"proxy": p}},
			{Name: "inner", Internal: true, Cluster: "a"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	get := func(path, choose string) string {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		if choose != "" {
			r.Header.Set("X-Choose", choose)
		}
		w := httptest.NewRecorder()
		p.ServeHTTP(w, r)
		return w.Body.String()
	}
	for range 20 {
		if got := get("/split/x", "c"); got != "c /v1/x" {
			t.Fatalf("chosen: %q", got)
		}
	}
	if res := results[len(results)-1]; res.Cluster != "c" || res.Route != "split" {
		t.Errorf("observed %+v", res)
	}
	seen := map[string]bool{}
	for range 40 {
		got := get("/split/x", "unknown")
		seen[got[:1]] = true
	}
	if !seen["a"] || !seen["b"] || seen["c"] {
		t.Errorf("an unknown name did not leave the split alone: %v", seen)
	}
	if got := get("/outer/y", "b"); got != "b /outer/y" {
		t.Errorf("internal route: %q", got)
	}
	if got := get("/outer/y", ""); got != "a /outer/y" {
		t.Errorf("internal route without a choice: %q", got)
	}
	ctx := lane.WithCluster(lane.WithCluster(t.Context(), "b"), "")
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/outer/z", nil)
	w := httptest.NewRecorder()
	p.ServeHTTP(w, r)
	if got := w.Body.String(); got != "a /outer/z" {
		t.Errorf("an empty name did not remove the choice: %q", got)
	}
}

type resultObserver func(lane.Result)

func (f resultObserver) Observe(*http.Request, string) func(lane.Result) { return f }
