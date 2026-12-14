package lane_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/luminyra/lane"
)

func TestInternalRoute(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.URL.Path)
	}))
	defer backend.Close()

	var seen []string
	p := lane.New(lane.Options{
		Logger:   slog.New(slog.DiscardHandler),
		Observer: observerFunc(func(route string) { seen = append(seen, route) }),
	})
	defer p.Close()
	get := func(h func(http.ResponseWriter, *http.Request), path string) (int, string) {
		w := httptest.NewRecorder()
		h(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w.Code, w.Body.String()
	}
	named := func(name string) func(http.ResponseWriter, *http.Request) {
		return func(w http.ResponseWriter, r *http.Request) { p.ServeRoute(w, r, name) }
	}
	if code, _ := get(named("hidden"), "/a"); code != http.StatusServiceUnavailable {
		t.Errorf("before Apply: %d", code)
	}

	err := p.Apply(lane.Config{
		Clusters: []lane.Cluster{{Name: "c", Endpoints: []lane.Endpoint{{Address: backend.Listener.Addr().String()}}}},
		Routes: []lane.Route{
			{Name: "hidden", Internal: true, Cluster: "c"},
			{Name: "open", Match: lane.Match{Prefix: "/open"}, Cluster: "c"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if code, _ := get(p.ServeHTTP, "/a"); code != http.StatusNotFound {
		t.Errorf("an internal route matched a request: %d", code)
	}
	if code, body := get(named("hidden"), "/a"); code != http.StatusOK || body != "/a" {
		t.Errorf("by name: %d %q", code, body)
	}
	if code, _ := get(named("open"), "/open"); code != http.StatusNotFound {
		t.Errorf("a public route served by name: %d", code)
	}
	if code, _ := get(named("hidden"), "/a/../b"); code != http.StatusBadRequest {
		t.Errorf("unsafe path: %d", code)
	}
	if len(seen) != 5 || seen[2] != "hidden" {
		t.Errorf("observed %q", seen)
	}

	err = p.Apply(lane.Config{
		Clusters: []lane.Cluster{{Name: "c", Endpoints: []lane.Endpoint{{Address: "127.0.0.1:1"}}}},
		Routes:   []lane.Route{{Name: "r", Internal: true, Cluster: "c", Match: lane.Match{Prefix: "/x"}}},
	})
	if err == nil {
		t.Error("an internal route with a match was accepted")
	}
}

type observerFunc func(route string)

func (f observerFunc) Observe(_ *http.Request, route string) func(lane.Result) {
	f(route)
	return nil
}
