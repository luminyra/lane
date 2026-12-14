package lane

import (
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// flaky answers with fail until it has been called n times.
func flaky(t testing.TB, n int32, fail, ok http.HandlerFunc) (string, *atomic.Int32) {
	var calls atomic.Int32
	s := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= n {
			fail(w, r)
			return
		}
		ok(w, r)
	})
	return addr(s), &calls
}

func status(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(code)
	}
}

// echo reads the whole body before answering, as an HTTP/1.1 server must.
func echo(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	w.Write(body)
}

func retrying(c Cluster, policy RetryPolicy) Config {
	cfg := simple(c)
	policy.Backoff = time.Millisecond
	cfg.Routes[0].Retry = &policy
	return cfg
}

func TestRetry(t *testing.T) {
	big := strings.Repeat("x", 4096)
	for _, tc := range []struct {
		name, method, body string
		chunked            bool
		policy             RetryPolicy
		fail               http.HandlerFunc
		status             int
		calls              int32
	}{
		{name: "status", method: "GET", fail: status(503), status: 200, calls: 2},
		{name: "status not listed", method: "GET", fail: status(500), status: 500, calls: 1},
		{name: "listed status", method: "GET", policy: RetryPolicy{Statuses: []int{500}}, fail: status(500), status: 200, calls: 2},
		{name: "body replayed", method: "PUT", body: "data", fail: status(503), status: 200, calls: 2},
		{name: "chunked body replayed", method: "PUT", body: "data", chunked: true, fail: status(503), status: 200, calls: 2},
		{name: "post is not repeated", method: "POST", body: "data", fail: status(503), status: 503, calls: 1},
		{name: "post allowed", method: "POST", body: "data", policy: RetryPolicy{AllowNonIdempotent: true}, fail: status(503), status: 200, calls: 2},
		{name: "body too long", method: "PUT", body: big, policy: RetryPolicy{BufferBytes: 1024}, fail: status(503), status: 503, calls: 1},
		{name: "chunked body too long", method: "PUT", body: big, chunked: true, policy: RetryPolicy{BufferBytes: 1024}, fail: status(503), status: 503, calls: 1},
		{name: "hangup", method: "GET", fail: func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, status: 200, calls: 2},
		{name: "per try timeout", method: "GET", policy: RetryPolicy{PerTryTimeout: 50 * time.Millisecond}, fail: func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }, status: 200, calls: 2},
		{name: "attempts", method: "GET", policy: RetryPolicy{Attempts: 1}, fail: status(503), status: 503, calls: 1},
	} {
		for _, proto := range []Protocol{HTTP1, H2C} {
			up, calls := flaky(t, 1, tc.fail, echo)
			results := make(chan Result, 1)
			// The same address twice is one endpoint, so list two that reach
			// the same server.
			c := cluster1("a", proto, up, strings.Replace(up, "127.0.0.1", "localhost", 1))
			p := newProxy(t, Options{Observer: observer(results)}, retrying(c, tc.policy))
			var body io.Reader
			if tc.body != "" {
				body = strings.NewReader(tc.body)
				if tc.chunked {
					body = io.NopCloser(body)
				}
			}
			s := front(t, p)
			res, got := do(t, client(t, HTTP1), request(t, tc.method, s.URL, body))
			r := <-results
			if res.StatusCode != tc.status || calls.Load() != tc.calls || r.Retries != int(tc.calls-1) {
				t.Errorf("%s %s: status %d, %d calls, %d retries", tc.name, proto, res.StatusCode, calls.Load(), r.Retries)
			}
			if tc.status == 200 && got != tc.body {
				t.Errorf("%s %s: body %d bytes, want %d", tc.name, proto, len(got), len(tc.body))
			}
		}
	}
}

func TestRetryConnectFailure(t *testing.T) {
	up := backend(t, echo)
	results := make(chan Result, 1)
	p := newProxy(t, Options{Observer: observer(results)}, retrying(cluster1("a", HTTP1, deadAddr(t), addr(up)), RetryPolicy{}))
	s := front(t, p)
	var retried int
	for range 4 {
		// Even a long POST is safe to send again: nothing was sent.
		body := strings.Repeat("y", 100<<10)
		res, got := do(t, client(t, HTTP1), request(t, "POST", s.URL, strings.NewReader(body)))
		r := <-results
		if res.StatusCode != 200 || got != body {
			t.Fatal(res.StatusCode, len(got))
		}
		if r.Retries == 1 {
			retried++
			if r.RetryCause != Connect || r.Endpoint != addr(up) {
				t.Errorf("%+v", r)
			}
		}
	}
	if retried != 2 {
		t.Error("retried", retried)
	}
}

func TestRetryGRPC(t *testing.T) {
	for _, tc := range []struct {
		code  int
		codes []string
		want  string
		calls int32
	}{
		{14, nil, "0", 2},
		{8, nil, "8", 1},
		{8, []string{"resource_exhausted"}, "0", 2},
	} {
		up, calls := flaky(t, 1, func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			grpcReply(w, "", tc.code)
		}, func(w http.ResponseWriter, r *http.Request) {
			msg, _ := readFrame(r.Body)
			grpcReply(w, "got "+msg, 0)
		})
		c := cluster1("a", H2C, up, strings.Replace(up, "127.0.0.1", "localhost", 1))
		s := front(t, newProxy(t, Options{}, retrying(c, RetryPolicy{AllowNonIdempotent: true, GRPCCodes: tc.codes})))
		req := grpcRequest(t, s.URL+"/s/M", io.NopCloser(&sliceReader{frame("m")}))
		res, body := do(t, client(t, H2C), req)
		if grpcStatus(res) != tc.want || calls.Load() != tc.calls {
			t.Error(tc.code, grpcStatus(res), calls.Load())
		}
		if tc.want == "0" && body != string(frame("got m")) {
			t.Errorf("%q", body)
		}
	}
}

func TestRetryBudgetAndExhaustion(t *testing.T) {
	up, calls := flaky(t, 1000, status(503), echo)
	c := cluster1("a", HTTP1, up, strings.Replace(up, "127.0.0.1", "localhost", 1))
	c.RetryBudget = RetryBudget{Ratio: 0.1, MinPerSecond: -1}
	p := newProxy(t, Options{}, retrying(c, RetryPolicy{Attempts: 8}))
	s := front(t, p)
	for range 20 {
		res, _ := get(t, s.URL)
		if res.StatusCode != 503 {
			t.Fatal(res.StatusCode)
		}
	}
	// 20 requests buy 2 retries.
	if n := calls.Load(); n > 23 {
		t.Error("budget allowed", n, "calls")
	}
	// With the budget to spare, attempts stop once every endpoint and the
	// limit are used up.
	c.RetryBudget = RetryBudget{Ratio: 10}
	p = newProxy(t, Options{}, retrying(c, RetryPolicy{Attempts: 3}))
	calls.Store(0)
	if res, _ := get(t, front(t, p).URL); res.StatusCode != 503 || calls.Load() != 3 {
		t.Error(res.StatusCode, calls.Load())
	}
}

func TestRetryInterrupted(t *testing.T) {
	up, _ := flaky(t, 1000, status(503), echo)
	c := cluster1("a", HTTP1, up, strings.Replace(up, "127.0.0.1", "localhost", 1))
	cfg := retrying(c, RetryPolicy{})
	cfg.Routes[0].Retry.Backoff = time.Hour
	cfg.Routes[0].Timeout = 50 * time.Millisecond
	res, body := get(t, front(t, newProxy(t, Options{}, cfg)).URL)
	if res.StatusCode != 504 {
		t.Error(res.StatusCode, body)
	}
}

// TestReplayUnderFire retries while the client is still sending, with
// attempts that read at their own pace.
func TestReplayUnderFire(t *testing.T) {
	var calls atomic.Int32
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		if n := calls.Add(1); n%2 == 1 {
			io.CopyN(io.Discard, r.Body, int64(n%7)*100)
			w.WriteHeader(503)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err == nil {
			w.Write(body)
		}
	})
	c := cluster1("a", H2C, addr(up), strings.Replace(addr(up), "127.0.0.1", "localhost", 1))
	c.RetryBudget = RetryBudget{Ratio: 100}
	s := front(t, newProxy(t, Options{}, retrying(c, RetryPolicy{AllowNonIdempotent: true, BufferBytes: 1 << 20})))
	for i := range 30 {
		var want strings.Builder
		pr, pw := io.Pipe()
		for j := range 50 {
			want.WriteString(strconv.Itoa(i*1000+j) + ";")
		}
		go func() {
			defer pw.Close()
			for part := range strings.SplitAfterSeq(want.String(), ";") {
				if _, err := io.WriteString(pw, part); err != nil {
					return
				}
				time.Sleep(20 * time.Microsecond)
			}
		}()
		res, got := do(t, client(t, H2C), request(t, "POST", s.URL, pr))
		if res.StatusCode == 200 && got != want.String() {
			t.Fatalf("request %d: a replayed body changed:\n%q\n%q", i, got, want.String())
		}
	}
}
