package lane

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// An upstream that resets a stream while the client is quiet must not leave
// the call hanging on the client's next message.
func TestResetWhileClientIdle(t *testing.T) {
	up := backend(t, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
	for name, retry := range map[string]*RetryPolicy{"once": nil, "retried": {AllowNonIdempotent: true}} {
		c := cluster1("a", H2C, addr(up), strings.Replace(addr(up), "127.0.0.1", "localhost", 1))
		cfg := simple(c)
		cfg.Routes[0].Retry = retry
		s := front(t, newProxy(t, Options{}, cfg))
		pr, pw := io.Pipe()
		t.Cleanup(func() { pw.Close() })
		hc := client(t, H2C)
		hc.Timeout = 3 * time.Second
		res, err := hc.Do(grpcRequest(t, s.URL+"/s/M", pr))
		if err != nil {
			t.Fatal(name, err)
		}
		res.Body.Close()
		if grpcStatus(res) != "14" {
			t.Error(name, res.Header)
		}
	}
}

// An upstream that answers before reading an upload must be heard while the
// client is still sending.
func TestEarlyResponse(t *testing.T) {
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		// Answer first; an HTTP/1.1 server drains the upload otherwise.
		http.NewResponseController(w).EnableFullDuplex()
		w.Header().Set("Content-Length", "2")
		w.WriteHeader(401)
		io.WriteString(w, "no")
		http.NewResponseController(w).Flush()
	})
	for _, proto := range []Protocol{HTTP1, H2C} {
		s := front(t, newProxy(t, Options{}, simple(cluster1("a", proto, addr(up)))))
		for _, head := range []string{"Content-Length: 1000000", "Transfer-Encoding: chunked"} {
			conn, err := net.Dial("tcp", addr(s))
			if err != nil {
				t.Fatal(err)
			}
			conn.SetDeadline(time.Now().Add(3 * time.Second))
			fmt.Fprintf(conn, "POST / HTTP/1.1\r\nHost: x\r\n%s\r\n\r\n", head)
			res, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Error(proto, head, err)
			} else if res.StatusCode != 401 {
				t.Error(proto, head, res.Status)
			}
			conn.Close()
		}
	}
}

// A client that stops sending must neither hide an upstream's reset nor hold
// off a time limit, which passes on its account.
func TestHTTP1ClientIdle(t *testing.T) {
	reset := addr(backend(t, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	silent := addr(backend(t, func(w http.ResponseWriter, r *http.Request) {
		http.NewResponseController(w).EnableFullDuplex()
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	for _, tc := range []struct {
		name      string
		proto     Protocol
		up        string
		configure func(*Route)
		status    int
	}{
		{"reset over h2c", H2C, reset, func(*Route) {}, 502},
		{"total timeout", HTTP1, silent, func(r *Route) { r.Timeout = 100 * time.Millisecond }, 408},
		{"total timeout over h2c", H2C, silent, func(r *Route) { r.Timeout = 100 * time.Millisecond }, 408},
		{"header timeout", HTTP1, silent, func(r *Route) { r.ResponseHeaderTimeout = 100 * time.Millisecond }, 408},
		{"per try timeout", HTTP1, silent, func(r *Route) {
			r.Retry = &RetryPolicy{PerTryTimeout: 100 * time.Millisecond, AllowNonIdempotent: true}
		}, 408},
	} {
		cfg := simple(cluster1("a", tc.proto, tc.up))
		tc.configure(&cfg.Routes[0])
		s := front(t, newProxy(t, Options{}, cfg))
		conn, err := net.Dial("tcp", addr(s))
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Now().Add(3 * time.Second))
		fmt.Fprint(conn, "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n")
		res, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Error(tc.name, err)
		} else if res.StatusCode != tc.status {
			t.Error(tc.name, res.Status)
		}
		conn.Close()
	}
}

// The same holds for an HTTP/2 client and an HTTP/1.1 upstream.
func TestHTTP2ClientIdle(t *testing.T) {
	silent := backend(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	})
	cfg := simple(cluster1("a", HTTP1, addr(silent)))
	cfg.Routes[0].Timeout = 100 * time.Millisecond
	s := front(t, newProxy(t, Options{}, cfg))
	pr, pw := io.Pipe()
	defer pw.Close()
	hc := client(t, H2C)
	hc.Timeout = 3 * time.Second
	res, err := hc.Do(request(t, "POST", s.URL, pr))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 408 {
		t.Error(res.Status)
	}
}
