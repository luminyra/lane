package lane

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/resil"
)

// spy is a ResponseWriter that records whether anything was written.
type spy struct {
	*httptest.ResponseRecorder
	wrote   bool
	flushes int
}

func newSpy() *spy { return &spy{ResponseRecorder: httptest.NewRecorder()} }

func (s *spy) WriteHeader(code int) {
	s.wrote = true
	s.ResponseRecorder.WriteHeader(code)
}

func (s *spy) Write(p []byte) (int, error) {
	s.wrote = true
	return s.ResponseRecorder.Write(p)
}

func (s *spy) Flush() {
	s.flushes++
	s.ResponseRecorder.Flush()
}

// upstreams returns a Next that sends method to each URL in turn.
func upstreams(method string, urls ...string) func(context.Context, int) (*Attempt, error) {
	return func(ctx context.Context, n int) (*Attempt, error) {
		if n > len(urls) {
			return nil, nil
		}
		req, err := http.NewRequestWithContext(ctx, method, urls[n-1], strings.NewReader("ping"))
		if err != nil {
			return nil, err
		}
		return &Attempt{Request: req, Target: n}, nil
	}
}

func clientRequest(method string) *http.Request {
	return httptest.NewRequest(method, "http://gateway.test/v1/chat", nil)
}

func TestForwardFailsOverToTheNextUpstream(t *testing.T) {
	down := backend(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "busy", http.StatusServiceUnavailable)
	})
	up := backend(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Connection", "X-Hop")
		w.Header().Set("X-Hop", "1")
		w.Header().Set("X-Upstream", "up")
		fmt.Fprintf(w, "got %s", body)
	})
	var f Forwarder
	var done []*Attempt
	w := newSpy()
	a, err := f.Forward(w, clientRequest(http.MethodGet), Plan{
		Next: upstreams(http.MethodGet, down.URL, up.URL),
		Done: func(a *Attempt) { done = append(done, a) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if a.N != 2 || a.Target != 2 || a.Verdict != Accept || !a.Written() {
		t.Fatalf("attempt = %+v", a)
	}
	if len(done) != 2 || done[0].Verdict != Retry || done[0].Response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("done = %+v", done)
	}
	if string(done[0].ErrorBody) != "busy\n" {
		t.Fatalf("error body = %q", done[0].ErrorBody)
	}
	if w.Code != http.StatusOK || w.Body.String() != "got ping" || w.Header().Get("X-Upstream") != "up" {
		t.Fatalf("client got %d %q %v", w.Code, w.Body, w.Header())
	}
	if w.Header().Get("X-Hop") != "" || w.Header().Get("Connection") != "" {
		t.Fatalf("hop-by-hop headers forwarded: %v", w.Header())
	}
	for _, at := range done {
		if at.Sent.IsZero() || at.Responded.IsZero() || at.Ended.Before(at.Sent) {
			t.Fatalf("times = %+v", at)
		}
	}
}

func TestForwardDefaultJudge(t *testing.T) {
	dead := "http://" + deadAddr(t)
	reset := backend(t, func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) })
	ok := backend(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ok") })
	busy := backend(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) })

	for _, tc := range []struct {
		name   string
		method string
		urls   []string
		want   error
		kinds  []ErrorKind
	}{
		{"unsent POST is retried", http.MethodPost, []string{dead, ok.URL}, nil, []ErrorKind{Connect, NoError}},
		{"reset POST is not retried", http.MethodPost, []string{reset.URL, ok.URL}, ErrUnanswered, []ErrorKind{Reset}},
		{"reset GET is retried", http.MethodGet, []string{reset.URL, ok.URL}, nil, []ErrorKind{Reset, NoError}},
		{"502 POST is accepted", http.MethodPost, []string{busy.URL, ok.URL}, nil, []ErrorKind{NoError}},
		{"no upstream left", http.MethodGet, []string{dead}, ErrUnanswered, []ErrorKind{Connect}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f Forwarder
			var kinds []ErrorKind
			w := newSpy()
			a, err := f.Forward(w, clientRequest(tc.method), Plan{
				Next: upstreams(tc.method, tc.urls...),
				Done: func(a *Attempt) { kinds = append(kinds, a.Kind) },
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if fmt.Sprint(kinds) != fmt.Sprint(tc.kinds) {
				t.Fatalf("kinds = %v, want %v", kinds, tc.kinds)
			}
			if tc.want != nil && (w.wrote || a.Written()) {
				t.Fatal("an unanswered call wrote to the client")
			}
		})
	}
}

// sse writes events, then breaks the connection when broken is set.
func sse(events []string, broken bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		for _, e := range events {
			fmt.Fprintf(w, "data: %s\n\n", e)
			w.(http.Flusher).Flush()
		}
		if broken {
			time.Sleep(10 * time.Millisecond)
			panic(http.ErrAbortHandler)
		}
	}
}

// shout is a Relay that translates each event of a stream to upper case, as
// a gateway translates between API dialects.
func shout(w http.ResponseWriter, a *Attempt) error {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Relay", "shout")
	w.WriteHeader(http.StatusOK)
	sc := bufio.NewScanner(a.Response.Body)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", strings.ToUpper(data)); err != nil {
			return err
		}
		w.(http.Flusher).Flush()
	}
	return sc.Err()
}

// failover is a Judge that sends every failure and every error status
// elsewhere, as a gateway with several providers does.
func failover(a *Attempt) Verdict {
	if a.Kind == Canceled {
		return Reject
	}
	if a.Err != nil || a.Response.StatusCode >= 400 {
		return Retry
	}
	return Accept
}

func TestForwardStreamFailsOverBeforeTheFirstByte(t *testing.T) {
	early := backend(t, sse(nil, true))
	good := backend(t, sse([]string{"hello", "world"}, false))
	var f Forwarder
	var done []*Attempt
	w := newSpy()
	a, err := f.Forward(w, clientRequest(http.MethodPost), Plan{
		Next:  upstreams(http.MethodPost, early.URL, good.URL),
		Judge: failover,
		Relay: shout,
		Done:  func(a *Attempt) { done = append(done, a) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(done) != 2 || done[0].Err == nil || done[0].Kind != Reset || done[0].Written() || done[0].Verdict != Retry {
		t.Fatalf("first attempt = %+v", done[0])
	}
	if a.N != 2 || !a.Written() || a.FirstByte.Before(a.Responded) {
		t.Fatalf("attempt = %+v", a)
	}
	if got := w.Body.String(); got != "data: HELLO\n\ndata: WORLD\n\n" {
		t.Fatalf("client got %q", got)
	}
	if w.Header().Get("X-Relay") != "shout" || w.Header().Get("Content-Type") != "text/event-stream" || w.flushes == 0 {
		t.Fatalf("header %v, %d flushes", w.Header(), w.flushes)
	}
}

func TestForwardStreamIsNotRetriedAfterTheFirstByte(t *testing.T) {
	broken := backend(t, sse([]string{"hello"}, true))
	var other atomic.Bool
	good := backend(t, func(w http.ResponseWriter, r *http.Request) { other.Store(true) })
	var f Forwarder
	var done int
	w := newSpy()
	a, err := f.Forward(w, clientRequest(http.MethodPost), Plan{
		Next:  upstreams(http.MethodPost, broken.URL, good.URL),
		Judge: failover,
		Relay: shout,
		Done:  func(*Attempt) { done++ },
	})
	if err == nil || errors.Is(err, ErrUnanswered) {
		t.Fatalf("err = %v, want the broken stream's", err)
	}
	if done != 1 || other.Load() || a.N != 1 || !a.Written() || a.Kind != Reset || a.Verdict != Accept {
		t.Fatalf("attempt = %+v, done %d, other %v", a, done, other.Load())
	}
	if got := w.Body.String(); got != "data: HELLO\n\n" {
		t.Fatalf("client got %q", got)
	}
}

func TestForwardUnanswered(t *testing.T) {
	limited := backend(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"type":"rate_limit_error"}}`)
	})
	f := Forwarder{ErrorBodyBytes: 9}
	var cooled []time.Duration
	w := newSpy()
	a, err := f.Forward(w, clientRequest(http.MethodPost), Plan{
		Next: upstreams(http.MethodPost, limited.URL, limited.URL, limited.URL, limited.URL),
		Judge: func(a *Attempt) Verdict {
			if a.Response != nil && a.Response.StatusCode == http.StatusTooManyRequests {
				d, _ := RetryAfter(a.Response.Header, time.Now())
				cooled = append(cooled, d)
				return Retry
			}
			return DefaultJudge(a)
		},
	})
	if !errors.Is(err, ErrUnanswered) || w.wrote {
		t.Fatalf("err = %v, wrote %v", err, w.wrote)
	}
	if a.N != 3 || len(cooled) != 3 || cooled[0] != 7*time.Second || string(a.ErrorBody) != `{"error":` {
		t.Fatalf("attempt %+v, cooled %v", a, cooled)
	}
}

func TestForwardEnds(t *testing.T) {
	ok := backend(t, func(w http.ResponseWriter, r *http.Request) {})
	refused := errors.New("budget refused")
	var f Forwarder
	if _, err := f.Forward(newSpy(), clientRequest(http.MethodGet), Plan{}); err == nil {
		t.Fatal("a plan without Next was accepted")
	}
	a, err := f.Forward(newSpy(), clientRequest(http.MethodGet), Plan{
		Next: func(context.Context, int) (*Attempt, error) { return nil, refused },
	})
	if a != nil || err != refused {
		t.Fatalf("got %v, %v", a, err)
	}
	a, err = f.Forward(newSpy(), clientRequest(http.MethodGet), Plan{
		Next: func(context.Context, int) (*Attempt, error) { return &Attempt{}, nil },
	})
	if err != ErrUnanswered || a.Kind != BadRequest || a.Verdict != Reject {
		t.Fatalf("got %+v, %v", a, err)
	}
	// A verdict out of range, or Accept without a response, rejects.
	for _, v := range []Verdict{0, 9, Accept} {
		a, err = f.Forward(newSpy(), clientRequest(http.MethodGet), Plan{
			Next:  upstreams(http.MethodGet, "http://"+deadAddr(t)),
			Judge: func(*Attempt) Verdict { return v },
		})
		if err != ErrUnanswered || a.Verdict != Reject {
			t.Fatalf("verdict %d: got %v, %v", v, a.Verdict, err)
		}
	}
	// The retry budget stops the second attempt.
	budget, _ := resil.NewRetryBudget(resil.RetryBudgetConfig{Ratio: 1e-9, MinPerSecond: resil.NoMinRetries})
	f = Forwarder{Budget: budget}
	a, err = f.Forward(newSpy(), clientRequest(http.MethodGet), Plan{
		Next:  upstreams(http.MethodGet, ok.URL, ok.URL),
		Judge: func(*Attempt) Verdict { return Retry },
	})
	if err != ErrUnanswered || a.N != 1 {
		t.Fatalf("got %+v, %v", a, err)
	}
}

func TestForwardTimeouts(t *testing.T) {
	slow := backend(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	})
	stall := backend(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: a\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	})
	f := Forwarder{HeaderTimeout: 30 * time.Millisecond}
	a, err := f.Forward(newSpy(), clientRequest(http.MethodPost), Plan{Next: upstreams(http.MethodPost, slow.URL)})
	if err != ErrUnanswered || a.Kind != Timeout {
		t.Fatalf("header timeout: %+v, %v", a, err)
	}
	f = Forwarder{IdleTimeout: 50 * time.Millisecond}
	w := newSpy()
	a, err = f.Forward(w, clientRequest(http.MethodPost), Plan{Next: upstreams(http.MethodPost, stall.URL)})
	if err == nil || a.Kind != Timeout || !a.Written() || w.Body.String() != "data: a\n\n" {
		t.Fatalf("idle timeout: %+v, %v, %q", a, err, w.Body)
	}
}

func TestForwardClientLeaves(t *testing.T) {
	hold := make(chan struct{})
	slow := backend(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-hold:
		}
	})
	defer close(hold)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(30*time.Millisecond, cancel)
	var f Forwarder
	a, err := f.Forward(newSpy(), clientRequest(http.MethodGet).WithContext(ctx), Plan{
		// The attempt's own context does not end with the client's.
		Next: func(_ context.Context, n int) (*Attempt, error) {
			return upstreams(http.MethodGet, slow.URL)(context.Background(), n)
		},
	})
	if !errors.Is(err, context.Canceled) || a.Kind != Canceled || a.Verdict != Reject {
		t.Fatalf("got %+v, %v", a, err)
	}

	// A client that has left gets no further attempt.
	f = Forwarder{Backoff: time.Hour}
	ctx, cancel = context.WithCancel(context.Background())
	time.AfterFunc(30*time.Millisecond, cancel)
	a, err = f.Forward(newSpy(), clientRequest(http.MethodGet).WithContext(ctx), Plan{
		Next:  upstreams(http.MethodGet, "http://"+deadAddr(t), slow.URL),
		Judge: func(*Attempt) Verdict { return Retry },
	})
	if !errors.Is(err, context.Canceled) || a.N != 1 {
		t.Fatalf("during the backoff: %+v, %v", a, err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	cancel()
	if a, err = f.Forward(newSpy(), clientRequest(http.MethodGet).WithContext(ctx), Plan{Next: upstreams(http.MethodGet, slow.URL)}); a != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("before the first attempt: %v, %v", a, err)
	}
}

func TestForwardBacksOff(t *testing.T) {
	f := Forwarder{Backoff: 20 * time.Millisecond, Attempts: 3}
	start := time.Now()
	dead := "http://" + deadAddr(t)
	a, err := f.Forward(newSpy(), clientRequest(http.MethodGet), Plan{Next: upstreams(http.MethodGet, dead, dead, dead, dead)})
	if err != ErrUnanswered || a.N != 3 {
		t.Fatalf("got %+v, %v", a, err)
	}
	// 10–20ms, then 20–40ms.
	if d := time.Since(start); d < 30*time.Millisecond {
		t.Fatalf("retried after %v", d)
	}
}

func TestForwardRelayFailures(t *testing.T) {
	ok := backend(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, `{"ok":true}`) })
	bad := errors.New("cannot translate")

	// A relay that fails before writing is judged again; accepted, what it
	// set is sent.
	w := newSpy()
	var judged int
	a, err := (&Forwarder{}).Forward(w, clientRequest(http.MethodPost), Plan{
		Next: upstreams(http.MethodPost, ok.URL),
		Judge: func(a *Attempt) Verdict {
			judged++
			return Accept
		},
		Relay: func(w http.ResponseWriter, a *Attempt) error {
			w.Header().Set("X-Held", "1")
			w.WriteHeader(http.StatusTeapot)
			return bad
		},
	})
	if err != bad || a.Kind != ProtocolError || judged != 2 || w.Code != http.StatusTeapot || w.Header().Get("X-Held") != "1" {
		t.Fatalf("got %+v, %v, judged %d, client %d %v", a, err, judged, w.Code, w.Header())
	}

	// Rejected, nothing of it reaches the client.
	w = newSpy()
	a, err = (&Forwarder{}).Forward(w, clientRequest(http.MethodPost), Plan{
		Next: upstreams(http.MethodPost, ok.URL),
		Relay: func(w http.ResponseWriter, a *Attempt) error {
			w.Header().Set("X-Held", "1")
			w.WriteHeader(http.StatusTeapot)
			w.(http.Flusher).Flush()
			_ = http.NewResponseController(w).Flush()
			_, _ = w.Write(nil)
			return bad
		},
	})
	if err != ErrUnanswered || a.Verdict != Reject || w.wrote || len(w.Header()) != 0 {
		t.Fatalf("got %+v, %v, client %v", a, err, w.Header())
	}

	// A relay that writes nothing and succeeds sends its status.
	w = newSpy()
	if _, err = (&Forwarder{}).Forward(w, clientRequest(http.MethodPost), Plan{
		Next: upstreams(http.MethodPost, ok.URL),
		Relay: func(w http.ResponseWriter, a *Attempt) error {
			w.WriteHeader(http.StatusEarlyHints) // not forwarded
			w.WriteHeader(http.StatusNoContent)
			w.WriteHeader(http.StatusOK) // ignored
			return nil
		},
	}); err != nil || w.Code != http.StatusNoContent {
		t.Fatalf("got %v, %d", err, w.Code)
	}

	// After the first byte the header is the client's.
	w = newSpy()
	if _, err = (&Forwarder{}).Forward(w, clientRequest(http.MethodPost), Plan{
		Next: upstreams(http.MethodPost, ok.URL),
		Relay: func(w http.ResponseWriter, a *Attempt) error {
			_, _ = io.WriteString(w, "x")
			w.Header().Set("X-Late", "1")
			w.WriteHeader(http.StatusTeapot)
			if w.(interface{ Unwrap() http.ResponseWriter }).Unwrap() == nil {
				return bad
			}
			return http.NewResponseController(w).Flush()
		},
	}); err != nil || w.Code != http.StatusOK || w.Header().Get("X-Late") != "1" {
		t.Fatalf("got %v, %d %v", err, w.Code, w.Header())
	}
}

// failingWriter fails every write, like a client that has gone.
type failingWriter struct{ *spy }

func (f failingWriter) Write([]byte) (int, error) { return 0, errors.New("client gone") }

func TestCopyResponse(t *testing.T) {
	trailers := backend(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Trailer", "X-Sum")
		_, _ = io.WriteString(w, "body")
		w.Header().Set("X-Sum", "42")
		w.Header().Set(http.TrailerPrefix+"X-Extra", "yes")
	})
	f := Forwarder{Transport: &http.Transport{Protocols: protocols(H2C)}}
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = f.Forward(w, r, Plan{Next: upstreams(http.MethodGet, trailers.URL)})
	}))
	defer front.Close()
	res, err := http.Get(front.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if string(body) != "body" || res.Trailer.Get("X-Sum") != "42" || res.Trailer.Get("X-Extra") != "yes" {
		t.Fatalf("got %q, trailer %v", body, res.Trailer)
	}

	// A client that cannot be written to ends the copy.
	ok := backend(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "body") })
	w := failingWriter{newSpy()}
	a, err := (&Forwarder{}).Forward(w, clientRequest(http.MethodGet), Plan{Next: upstreams(http.MethodGet, ok.URL)})
	if err == nil || a.Kind != ProtocolError {
		t.Fatalf("got %+v, %v", a, err)
	}
}

func TestForwardErrorBodyFailure(t *testing.T) {
	cut := backend(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "partial")
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	a, err := (&Forwarder{}).Forward(newSpy(), clientRequest(http.MethodPost), Plan{Next: upstreams(http.MethodPost, cut.URL)})
	if err != ErrUnanswered || a.Kind != Reset || string(a.ErrorBody) != "partial" {
		t.Fatalf("got %+v, %v", a, err)
	}
	// Without reading ahead the body is the relay's.
	f := Forwarder{ErrorBodyBytes: -1}
	w := newSpy()
	if a, _ = f.Forward(w, clientRequest(http.MethodGet), Plan{Next: upstreams(http.MethodGet, cut.URL)}); a.ErrorBody != nil || w.Code != http.StatusInternalServerError {
		t.Fatalf("got %+v, %d", a, w.Code)
	}
}

func TestForwardTLSFailureIsUnsent(t *testing.T) {
	s, _ := tlsBackend(t, func(w http.ResponseWriter, r *http.Request) {})
	ok := backend(t, func(w http.ResponseWriter, r *http.Request) {})
	var kinds []ErrorKind
	a, err := (&Forwarder{}).Forward(newSpy(), clientRequest(http.MethodPost), Plan{
		Next: upstreams(http.MethodPost, s.URL, ok.URL),
		Done: func(a *Attempt) { kinds = append(kinds, a.Kind) },
	})
	if err != nil || a.N != 2 || kinds[0] != TLSError {
		t.Fatalf("got %+v, %v, %v", a, err, kinds)
	}
}

func TestClassifyAttempt(t *testing.T) {
	bg := context.Background()
	if e := classifyAttempt(bg, bg, true, errors.New("http2: server sent GOAWAY and closed the connection; PROTOCOL_ERROR")); e != errProtocol {
		t.Fatalf("got %v", e)
	}
	if e := classifyAttempt(bg, bg, true, io.ErrUnexpectedEOF); e != errReset {
		t.Fatalf("got %v", e)
	}
}

func TestVerdictString(t *testing.T) {
	for v, want := range map[Verdict]string{0: "", Accept: "accept", Retry: "retry", Reject: "reject", 7: "verdict(7)"} {
		if got := v.String(); got != want {
			t.Errorf("%d: got %q, want %q", v, got, want)
		}
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC)
	for v, want := range map[string]time.Duration{
		"":                              -1,
		"soon":                          -1,
		"-3":                            -1,
		" 120 ":                         2 * time.Minute,
		"Tue, 15 Dec 2026 08:00:30 GMT": 30 * time.Second,
		"Tue, 15 Dec 2026 07:00:00 GMT": 0,
		"99999999999999999999999":       -1,
		"9223372036854775807":           time.Duration(1<<63-1) / time.Second * time.Second,
	} {
		h := http.Header{}
		if v != "" {
			h.Set("Retry-After", v)
		}
		d, ok := RetryAfter(h, now)
		if want < 0 && ok || want >= 0 && (!ok || d != want) {
			t.Errorf("%q: got %v, %v", v, d, ok)
		}
	}
}

func ExampleForwarder() {
	// Two providers of a model: the first is rate limited, the second
	// answers with a stream that the gateway translates as it relays it.
	limited := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "30")
		http.Error(w, `{"error":"rate limited"}`, http.StatusTooManyRequests)
	}))
	defer limited.Close()
	streaming := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: hello\n\ndata: world\n\n")
	}))
	defer streaming.Close()

	providers := []string{limited.URL, streaming.URL}
	body := []byte(`{"model":"m","stream":true}`)
	var f Forwarder
	gateway := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a, err := f.Forward(w, r, Plan{
			Next: func(ctx context.Context, n int) (*Attempt, error) {
				if n > len(providers) {
					return nil, nil
				}
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, providers[n-1], bytes.NewReader(body))
				if err != nil {
					return nil, err
				}
				req.Header.Set("Authorization", "Bearer key-of-provider")
				return &Attempt{Request: req, Target: n}, nil
			},
			Judge: func(a *Attempt) Verdict {
				if a.Response != nil && a.Response.StatusCode == http.StatusTooManyRequests {
					d, _ := RetryAfter(a.Response.Header, time.Now())
					fmt.Printf("provider %d cools down for %v\n", a.Target, d)
					return Retry
				}
				return DefaultJudge(a)
			},
			// Translate each event as it arrives; here, to upper case.
			Relay: func(w http.ResponseWriter, a *Attempt) error {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				events := bufio.NewScanner(a.Response.Body)
				for events.Scan() {
					if data, ok := strings.CutPrefix(events.Text(), "data: "); ok {
						fmt.Fprintf(w, "data: %s\n\n", strings.ToUpper(data))
						w.(http.Flusher).Flush()
					}
				}
				return events.Err()
			},
		})
		if errors.Is(err, ErrUnanswered) {
			http.Error(w, "no provider answered", http.StatusBadGateway)
			return
		}
		fmt.Printf("provider %d answered\n", a.Target)
	})

	w := httptest.NewRecorder()
	gateway.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
	fmt.Print(w.Body.String())
	// Output:
	// provider 1 cools down for 30s
	// provider 2 answered
	// data: HELLO
	//
	// data: WORLD
}
