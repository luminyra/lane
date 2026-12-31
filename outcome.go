package lane

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type outcomeKey struct{}

// Outcome tells the middleware of a route, once the route's handler has
// returned or panicked, what a status cannot: whether the way a request ended
// says anything about the upstream. Create one with [WithOutcome].
type Outcome struct{ inconclusive atomic.Bool }

// WithOutcome returns a context for a request that is passed on to the handler
// of a route, and the Outcome that the handler reports to.
func WithOutcome(ctx context.Context) (context.Context, *Outcome) {
	o := new(Outcome)
	return context.WithValue(ctx, outcomeKey{}, o), o
}

// Inconclusive reports whether the request ended in a way that says nothing
// about the health of the upstream, so that a circuit breaker should count it
// neither as a failure nor as a success: the client's request was unusable or
// arrived too slowly, also for the upstream, the client took the response too slowly, the time limit
// of a stream or the client's own passed, or the cluster's MaxRequests refused
// it. On an internal route the limits that the request names are those of the
// handler that made it, which knows best whose they are, and do not count as
// the client's.
func (o *Outcome) Inconclusive() bool { return o.inconclusive.Load() }

// ClientDeadline returns the time limit that the client of a request set with
// a Grpc-Timeout or Connect-Timeout-Ms header, the shorter one if it sent
// both, and whether it set any. Many upstreams honor these headers whatever
// the protocol, so a deadline that such a request exceeded is the client's
// choice. A limit that cannot be read counts as zero, because an upstream may
// still make something of it.
func ClientDeadline(h http.Header) (time.Duration, bool) {
	limit, ok := time.Duration(math.MaxInt64), false
	for _, v := range h["Grpc-Timeout"] {
		d, _ := grpcTimeout(v)
		limit, ok = min(limit, d), true
	}
	for _, v := range h["Connect-Timeout-Ms"] {
		n, _ := strconv.ParseUint(v, 10, 63)
		d := time.Duration(math.MaxInt64)
		if n <= uint64(d/time.Millisecond) {
			d = time.Duration(n) * time.Millisecond
		}
		limit, ok = min(limit, d), true
	}
	if !ok {
		return 0, false
	}
	return limit, true
}

// clientWait measures how long an exchange waits for its client to send more
// of the request or to take more of the response. A nil one measures nothing.
type clientWait struct {
	mu    sync.Mutex
	waits int // running; the client may send and receive at once
	since time.Time
	total time.Duration
	// longest is the longest wait that has ended.
	longest time.Duration
}

func (c *clientWait) begin() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waits++; c.waits == 1 {
		c.since = time.Now()
	}
}

func (c *clientWait) end() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waits--; c.waits == 0 {
		waited := time.Since(c.since)
		c.total += waited
		c.longest = max(c.longest, waited)
	}
}

// waited returns how long the client was waited for, and whether it is now.
func (c *clientWait) waited() (total time.Duration, now bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waits > 0 {
		return c.total + time.Since(c.since), true
	}
	return c.total, false
}

// stallTime is how long a client is waited for before an upstream may be
// thought to have given up on it.
const stallTime = time.Second

// stalled reports whether an upstream that broke off after elapsed may have
// had enough of waiting for the client, which had been waited for as long as
// before when it began.
func (c *clientWait) stalled(before, elapsed time.Duration) bool {
	total, _ := c.waited()
	return total-before >= max(stallTime, elapsed/2)
}

// paused reports whether the client once took so long that an upstream with a
// limit for each write may have given up on it, however well it read before.
func (c *clientWait) paused() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.longest >= stallTime
}

// heldUp reports whether the client is why a time limit passed that began when
// it had been waited for as long as before: it is waited for now, or it took
// most of the time and left the upstream too little.
func (c *clientWait) heldUp(before, limit time.Duration) bool {
	total, now := c.waited()
	return now || total-before > limit/2
}
