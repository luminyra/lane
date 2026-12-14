package lane_test

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"

	"github.com/luminyra/lane"
	"github.com/luminyra/veto"
)

func upstream(name string) (address string, stop func()) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s got %s", name, r.URL.Path)
	}))
	return s.Listener.Addr().String(), s.Close
}

func fetch(h http.Handler, path string, headers ...string) string {
	r := httptest.NewRequest("GET", path, nil)
	for i := 0; i+1 < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	body, _ := io.ReadAll(w.Body)
	return fmt.Sprintf("%d %s", w.Code, body)
}

func ExampleProxy() {
	stable, stop := upstream("stable")
	defer stop()
	canary, stop := upstream("canary")
	defer stop()

	proxy := lane.New(lane.Options{Logger: slog.New(slog.DiscardHandler)})
	defer proxy.Close()
	err := proxy.Apply(lane.Config{
		Clusters: []lane.Cluster{
			{Name: "users", Endpoints: []lane.Endpoint{{Address: stable}}},
			{Name: "users-canary", Endpoints: []lane.Endpoint{{Address: canary}}},
		},
		Routes: []lane.Route{
			{Name: "users", Cluster: "users", Match: lane.Match{Prefix: "/api/users"},
				Rewrite: lane.Rewrite{Prefix: "/v1"}},
			{Name: "users-canary", Cluster: "users-canary", Match: lane.Match{Prefix: "/api/users",
				Headers: []lane.HeaderMatch{{Name: "X-Canary"}}}},
		},
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(fetch(proxy, "/api/users/7"))
	fmt.Println(fetch(proxy, "/api/users/7", "X-Canary", "1"))
	// Output:
	// 200 stable got /v1/7
	// 200 canary got /api/users/7
}

func ExampleConfig_Validate() {
	err := lane.Config{
		Routes: []lane.Route{{Name: "a", Cluster: "nowhere", Match: lane.Match{Prefix: "api"}}},
	}.Validate()
	if e, ok := errors.AsType[*veto.Error](err); ok {
		for _, v := range e.Violations {
			fmt.Println(v.Field, v.Message)
		}
	}
	// Output:
	// routes[0].match.prefix must be a path starting with /
	// routes[0].cluster names no cluster
}

func ExampleOptions_wrap() {
	address, stop := upstream("admin")
	defer stop()

	proxy := lane.New(lane.Options{
		Wrap: func(route lane.Route, next http.Handler) (http.Handler, error) {
			key, ok := route.Plugins["api_key"].(string)
			if !ok {
				return next, nil
			}
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Api-Key") != key {
					w.WriteHeader(http.StatusUnauthorized)
					io.WriteString(w, "missing key")
					return
				}
				next.ServeHTTP(w, r)
			}), nil
		},
	})
	defer proxy.Close()
	if err := proxy.Apply(lane.Config{
		Clusters: []lane.Cluster{{Name: "admin", Endpoints: []lane.Endpoint{{Address: address}}}},
		Routes: []lane.Route{{Name: "admin", Cluster: "admin",
			Plugins: map[string]any{"api_key": "k1"}}},
	}); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(fetch(proxy, "/stats"))
	fmt.Println(fetch(proxy, "/stats", "X-Api-Key", "k1"))
	// Output:
	// 401 missing key
	// 200 admin got /stats
}
