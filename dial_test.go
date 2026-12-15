package lane_test

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/luminyra/lane"
)

func echoListener(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(c, c); _ = c.Close() }()
		}
	}()
	return l.Addr().String()
}

func TestDial(t *testing.T) {
	p := lane.New(lane.Options{Logger: slog.New(slog.DiscardHandler)})
	defer p.Close()
	if _, err := p.Dial(t.Context(), "db", ""); err == nil {
		t.Error("dialed before Apply")
	}
	// The first endpoint refuses, so Dial goes on to the second.
	err := p.Apply(lane.Config{
		Clusters: []lane.Cluster{
			{Name: "db", MaxRequests: 2, Endpoints: []lane.Endpoint{{Address: "127.0.0.1:1"}, {Address: echoListener(t)}}},
			{Name: "down", Endpoints: []lane.Endpoint{{Address: "127.0.0.1:1"}}},
		},
		Routes: []lane.Route{{Name: "r", Cluster: "db"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"none", "down"} {
		if _, err := p.Dial(t.Context(), name, ""); err == nil {
			t.Errorf("dialed %s", name)
		}
	}
	var open []net.Conn
	for range 2 {
		c, err := p.Dial(t.Context(), "db", "caller")
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, c)
		if _, err := c.Write([]byte("hi")); err != nil {
			t.Fatal(err)
		}
		if err := c.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
			t.Fatal(err)
		}
		if got, err := io.ReadAll(c); err != nil || string(got) != "hi" {
			t.Errorf("echo: %q, %v", got, err)
		}
	}
	if _, err := p.Dial(t.Context(), "db", ""); err == nil {
		t.Error("dialed past max_requests")
	}
	_ = open[0].Close()
	_ = open[0].Close() // releases once
	c, err := p.Dial(t.Context(), "db", "")
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	_ = open[1].Close()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Dial(ctx, "db", ""); err == nil {
		t.Error("dialed with a canceled context")
	}
}

func TestDialTLS(t *testing.T) {
	backend := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer backend.Close()
	for name, trusted := range map[string]bool{"trusted": true, "unknown": false} {
		opts := lane.Options{Logger: slog.New(slog.DiscardHandler)}
		if trusted {
			opts.TLS = map[string]*tls.Config{"c": backend.Client().Transport.(*http.Transport).TLSClientConfig}
		}
		p := lane.New(opts)
		err := p.Apply(lane.Config{
			Clusters: []lane.Cluster{{Name: "c", TLS: true, Endpoints: []lane.Endpoint{{Address: backend.Listener.Addr().String()}}}},
			Routes:   []lane.Route{{Name: "r", Cluster: "c"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		c, err := p.Dial(t.Context(), "c", "")
		if (err == nil) != trusted {
			t.Errorf("%s: %v", name, err)
		}
		if err == nil {
			_ = c.Close()
		}
		_ = p.Close()
	}
}

func TestApplyWithTLS(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	p := lane.New(lane.Options{})
	defer p.Close()
	cfg := lane.Config{Clusters: []lane.Cluster{{Name: "c", TLS: true, Endpoints: []lane.Endpoint{{Address: server.Listener.Addr().String()}}}}, Routes: []lane.Route{{Name: "a", Cluster: "c"}}}
	if err := p.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	keys := map[string]*tls.Config{"c": server.Client().Transport.(*http.Transport).TLSClientConfig}
	if err := p.ApplyWithTLS(cfg, keys); err != nil {
		t.Fatal(err)
	}
	clear(keys)
	conn, err := p.Dial(t.Context(), "c", "")
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if err := p.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	if conn, err = p.Dial(t.Context(), "c", ""); err == nil {
		conn.Close()
		t.Fatal("kept old roots")
	}
}
