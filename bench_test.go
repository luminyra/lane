package lane

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"
)

// reverseProxy is httputil.ReverseProxy set up like lane: the same transport
// settings, pooled copy buffers, the client's Host and X-Forwarded headers.
func reverseProxy(b *testing.B, proto Protocol, target string) *httputil.ReverseProxy {
	var protos http.Protocols
	if proto == H2C {
		protos.SetUnencryptedHTTP2(true)
	} else {
		protos.SetHTTP1(true)
	}
	tr := newTransport(Connection{}, protos, nil)
	b.Cleanup(tr.CloseIdleConnections)
	p := New(Options{})
	u := &url.URL{Scheme: "http", Host: target}
	return &httputil.ReverseProxy{
		Transport:  tr,
		BufferPool: p.buffers.Slices(copyBufferSize),
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(u)
			r.Out.Host = r.In.Host
			r.SetXForwarded()
		},
	}
}

func benchBackend(b *testing.B, size int) string {
	body := bytes.Repeat([]byte("x"), size)
	return addr(backend(b, func(w http.ResponseWriter, r *http.Request) {
		if isGRPC(r.Header) {
			msg, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/grpc")
			w.Write(msg)
			w.Header().Set(http.TrailerPrefix+"Grpc-Status", "0")
			return
		}
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write(body)
	}))
}

func BenchmarkProxy(b *testing.B) {
	for _, bc := range []struct {
		name  string
		proto Protocol
		grpc  bool
		size  int
	}{
		{name: "HTTP1/1KB", proto: HTTP1, size: 1 << 10},
		{name: "HTTP1/64KB", proto: HTTP1, size: 64 << 10},
		{name: "H2C/1KB", proto: H2C, size: 1 << 10},
		{name: "gRPC", proto: H2C, grpc: true},
	} {
		up := benchBackend(b, bc.size)
		for _, impl := range []string{"lane", "ReverseProxy"} {
			b.Run(bc.name+"/"+impl, func(b *testing.B) {
				var h http.Handler
				if impl == "lane" {
					h = newProxy(b, Options{}, simple(cluster1("a", bc.proto, up)))
				} else {
					h = reverseProxy(b, bc.proto, up)
				}
				s := front(b, h)
				c := client(b, bc.proto)
				c.Timeout = 0
				c.Transport.(*http.Transport).MaxIdleConnsPerHost = 256
				msg := string(frame(strings.Repeat("m", 128)))
				b.ReportAllocs()
				b.SetParallelism(4)
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						req, _ := http.NewRequest("GET", s.URL+"/pkg.Service/Method", nil)
						if bc.grpc {
							req, _ = http.NewRequest("POST", s.URL+"/pkg.Service/Method", strings.NewReader(msg))
							req.Header.Set("Content-Type", "application/grpc")
							req.Header.Set("Te", "trailers")
						}
						res, err := c.Do(req)
						if err != nil {
							b.Error(err)
							return
						}
						io.Copy(io.Discard, res.Body)
						res.Body.Close()
						if res.StatusCode != 200 {
							b.Error(res.Status)
							return
						}
					}
				})
			})
		}
	}
}

// BenchmarkHandler calls the handler itself, leaving out the client and the
// server in front of it, to show the proxy's own share more clearly. The
// allocations of the upstream server are still counted.
func BenchmarkHandler(b *testing.B) {
	up := benchBackend(b, 1<<10)
	for _, impl := range []string{"lane", "lane+retry+timeout", "lane+observer", "ReverseProxy"} {
		b.Run(impl, func(b *testing.B) {
			var h http.Handler
			switch impl {
			case "ReverseProxy":
				h = reverseProxy(b, HTTP1, up)
			default:
				cfg := simple(cluster1("a", HTTP1, up))
				opts := Options{}
				if impl == "lane+retry+timeout" {
					cfg.Routes[0].Retry = &RetryPolicy{}
					cfg.Routes[0].Timeout = 1e10
				}
				if impl == "lane+observer" {
					opts.Observer = nopObserver{}
				}
				h = newProxy(b, opts, cfg)
			}
			req := httptest.NewRequest("GET", "/pkg.Service/Method", nil)
			req.Header.Set("User-Agent", "bench")
			req.Header.Set("Accept", "*/*")
			ctx := b.Context()
			w := &discard{header: http.Header{}}
			b.ReportAllocs()
			for b.Loop() {
				clear(w.header)
				h.ServeHTTP(w, req.WithContext(ctx))
			}
			if w.status != 200 {
				b.Fatal(w.status)
			}
		})
	}
}

type nopObserver struct{}

func (nopObserver) Observe(*http.Request, string) func(Result) { return func(Result) {} }

type discard struct {
	header http.Header
	status int
}

func (d *discard) Header() http.Header         { return d.header }
func (d *discard) Write(p []byte) (int, error) { return len(p), nil }
func (d *discard) WriteHeader(status int)      { d.status = status }

func BenchmarkMatch(b *testing.B) {
	rt := testRouter(b, routingTable...)
	r := httptest.NewRequest("GET", "http://x.example.com/api/users/42/posts/7", nil)
	b.ReportAllocs()
	for b.Loop() {
		rt.match(r)
	}
}

func BenchmarkPick(b *testing.B) {
	for _, policy := range []Policy{RoundRobin, Random, LeastRequest, PeakEWMA, RingHash} {
		b.Run(string(policy), func(b *testing.B) {
			c := testCluster(b, policy, 1, 2, 3, 1, 2, 3, 1, 2)
			b.ReportAllocs()
			var key uint64
			for b.Loop() {
				key += 0x9e3779b97f4a7c15
				c.pick(key, true, nil)
			}
		})
	}
}
