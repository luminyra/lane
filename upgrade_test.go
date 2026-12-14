package lane

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"
)

// echoUpgrade switches to a protocol that echoes lines until the client
// closes its side, then says goodbye.
func echoUpgrade(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Upgrade") == "" {
		fmt.Fprint(w, "plain ", r.Header.Get("Connection"), r.Header.Get("Http2-Settings"))
		return
	}
	protocol := r.Header.Get("Upgrade")
	if r.URL.Path == "/other" {
		protocol = "something-else"
	}
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: %s\r\nX-Up: 1\r\n\r\n", protocol)
	rw.Flush()
	for {
		line, err := rw.ReadString('\n')
		if err != nil {
			break
		}
		fmt.Fprint(rw, "echo ", line)
		rw.Flush()
	}
	fmt.Fprint(rw, "bye\n")
	rw.Flush()
}

func dialUpgrade(t *testing.T, url, path, protocol string) (net.Conn, *bufio.Reader, *http.Response) {
	t.Helper()
	conn, err := net.Dial("tcp", strings.TrimPrefix(url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: x\r\nConnection: keep-alive, Upgrade\r\nUpgrade: %s\r\nHttp2-Settings: AAMAAABk\r\n\r\n", path, protocol)
	br := bufio.NewReader(conn)
	res, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	return conn, br, res
}

func TestUpgrade(t *testing.T) {
	up := backend(t, echoUpgrade)
	for _, proto := range []Protocol{HTTP1, H2C} {
		results := make(chan Result, 1)
		cfg := simple(cluster1("a", proto, addr(up)))
		cfg.Routes[0].Timeout = 30 * time.Millisecond
		cfg.Routes[0].IdleTimeout = time.Minute
		cfg.Routes[0].ResponseHeaders = HeaderRules{Set: map[string]string{"X-Mod": "m"}}
		s := front(t, newProxy(t, Options{Observer: observer(results)}, cfg))
		conn, br, res := dialUpgrade(t, s.URL, "/", "websocket")
		if res.StatusCode != 101 || res.Header.Get("X-Up") != "1" || res.Header.Get("X-Mod") != "m" || res.Header.Get("Upgrade") != "websocket" {
			t.Fatal(res.StatusCode, res.Header)
		}
		time.Sleep(60 * time.Millisecond) // Timeout does not apply
		for i := range 3 {
			fmt.Fprintf(conn, "line %d\n", i)
			if got, err := br.ReadString('\n'); got != fmt.Sprintf("echo line %d\n", i) {
				t.Fatal(got, err)
			}
		}
		// A half close reaches the upstream, whose answer still arrives.
		conn.(*net.TCPConn).CloseWrite()
		if rest, _ := io.ReadAll(br); string(rest) != "bye\n" {
			t.Error(string(rest))
		}
		if r := <-results; r.Status != 101 {
			t.Errorf("%+v", r)
		}
	}
}

func TestUpgradeEnds(t *testing.T) {
	up := backend(t, echoUpgrade)
	before := runtime.NumGoroutine()
	for name, configure := range map[string]func(*Route){
		"stream": func(r *Route) { r.StreamTimeout = 50 * time.Millisecond },
		"idle":   func(r *Route) { r.IdleTimeout = 50 * time.Millisecond },
		"close":  func(*Route) {},
	} {
		cfg := simple(cluster1("a", HTTP1, addr(up)))
		configure(&cfg.Routes[0])
		p := newProxy(t, Options{}, cfg)
		s := front(t, p)
		_, br, res := dialUpgrade(t, s.URL, "/", "websocket")
		if res.StatusCode != 101 {
			t.Fatal(res.Status)
		}
		if name == "close" {
			p.Close()
		}
		if _, err := br.ReadString('\n'); err == nil {
			t.Error(name, "tunnel stayed open")
		}
		s.Close()
	}
	eventually(t, "tunnel goroutines to stop", func() bool { return runtime.NumGoroutine() <= before+2 })
}

func TestUpgradeRefused(t *testing.T) {
	up := backend(t, echoUpgrade)
	p := newProxy(t, Options{}, simple(cluster1("a", HTTP1, addr(up))))
	s := front(t, p)
	// h2c upgrades are not forwarded, so requests cannot be tunneled past
	// the routes.
	if _, br, res := dialUpgrade(t, s.URL, "/", "h2c"); res.StatusCode != 200 {
		t.Error(res.Status)
	} else {
		body := make([]byte, res.ContentLength)
		io.ReadFull(br, body)
		if string(body) != "plain " {
			t.Errorf("%q", body)
		}
	}
	if _, _, res := dialUpgrade(t, s.URL, "/other", "websocket"); res.StatusCode != 502 {
		t.Error("switched to the wrong protocol:", res.Status)
	}
	if _, _, res := dialUpgrade(t, s.URL, "/", "bad\tvalue"); res.StatusCode != 400 {
		t.Error(res.Status)
	}
	// A wrapper that hides Hijack cannot upgrade.
	hidden := front(t, newProxy(t, Options{Wrap: func(_ Route, next http.Handler) (http.Handler, error) {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(struct{ http.ResponseWriter }{w}, r)
		}), nil
	}}, simple(cluster1("a", HTTP1, addr(up)))))
	if _, _, res := dialUpgrade(t, hidden.URL, "/", "websocket"); res.StatusCode != 400 {
		t.Error(res.Status)
	}
}
