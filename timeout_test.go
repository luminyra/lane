package lane

import (
	"io"
	"net/http"
	"testing"
	"time"
)

func TestTimeouts(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/trickle" {
			for range 20 {
				io.WriteString(w, ".")
				w.(http.Flusher).Flush()
				time.Sleep(10 * time.Millisecond)
			}
		}
		if r.URL.Path == "/sse" {
			w.Header().Set("Content-Type", "text/event-stream")
			w.(http.Flusher).Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(300 * time.Millisecond):
		}
	})
	for _, tc := range []struct {
		name, path string
		configure  func(*Route)
		status     int
		cut        bool
	}{
		{"total before headers", "/", func(r *Route) { r.Timeout = 50 * time.Millisecond }, 504, false},
		{"response header", "/", func(r *Route) { r.ResponseHeaderTimeout = 50 * time.Millisecond }, 504, false},
		{"idle before headers", "/", func(r *Route) { r.IdleTimeout = 50 * time.Millisecond }, 504, false},
		{"total during the body", "/trickle", func(r *Route) { r.Timeout = 50 * time.Millisecond }, 200, true},
		{"idle spares a moving body", "/trickle", func(r *Route) { r.IdleTimeout = 150 * time.Millisecond }, 200, true},
		{"stream timeout of SSE", "/sse", func(r *Route) { r.StreamTimeout = 50 * time.Millisecond }, 200, true},
		{"header timer stops at headers", "/trickle", func(r *Route) { r.ResponseHeaderTimeout = 50 * time.Millisecond }, 200, false},
	} {
		cfg := simple(cluster1("a", HTTP1, addr(up)))
		tc.configure(&cfg.Routes[0])
		s := front(t, newProxy(t, Options{}, cfg))
		res, err := client(t, HTTP1).Do(request(t, "GET", s.URL+tc.path, nil))
		if err != nil {
			t.Fatal(tc.name, err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode != tc.status || (err != nil) != tc.cut {
			t.Error(tc.name, res.StatusCode, err, string(body))
		}
		if tc.name == "idle spares a moving body" && len(body) != 20 {
			t.Error(tc.name, len(body))
		}
	}
}
