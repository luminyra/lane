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
