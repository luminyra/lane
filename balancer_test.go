package lane

import (
	"fmt"
	"testing"
	"time"

	"github.com/luminyra/disc"
)

func testCluster(t testing.TB, policy Policy, weights ...uint32) *cluster {
	t.Helper()
	lb := LoadBalancing{Policy: policy, HashHeader: "x-user"}
	c := newCluster(Cluster{Name: "c", LoadBalancing: lb}, nil, nil, quiet)
	t.Cleanup(func() { c.retire(); c.drain() })
	in := make([]disc.Instance, len(weights))
	for i, w := range weights {
		in[i] = disc.Instance{Addr: fmt.Sprintf("10.0.0.%d:80", i), Weight: w}
	}
	c.update(in, nil)
	return c
}

func shares(c *cluster, n int) map[string]int {
	got := map[string]int{}
	for i := range n {
		got[c.pick(hashString(fmt.Sprint(i)), true, nil).addr]++
	}
	return got
}

func TestBalancerShares(t *testing.T) {
	const n = 30000
	for _, policy := range []Policy{RoundRobin, Random, LeastRequest, PeakEWMA, RingHash} {
		for _, weights := range [][]uint32{{1, 1, 1}, {100, 200, 300}} {
			c := testCluster(t, policy, weights...)
			got := shares(c, n)
			var total uint32
			for _, w := range weights {
				total += w
			}
			for i, w := range weights {
				share := float64(got[fmt.Sprintf("10.0.0.%d:80", i)]) / n
				want := float64(w) / float64(total)
				// Two choices favor weight less than proportionally when
				// nothing is in flight.
				if policy == LeastRequest || policy == PeakEWMA {
					if weights[0] == 1 && (share < 0.25 || share > 0.42) {
						t.Errorf("%s %v: endpoint %d got %.3f", policy, weights, i, share)
					}
					continue
				}
				tolerance := 0.02
				if policy == RingHash {
					tolerance = 0.07
				}
				if share < want-tolerance || share > want+tolerance {
					t.Errorf("%s %v: endpoint %d got %.3f, want %.3f", policy, weights, i, share, want)
				}
			}
		}
	}
	// Weights too large for a schedule of their own are scaled.
	c := testCluster(t, RoundRobin, 1<<20, 1<<19+1)
	if s := c.set.Load(); len(s.schedule) == 0 || len(s.schedule) > maxSchedule {
		t.Error(len(c.set.Load().schedule))
	}
}

func TestLoadAwarePicks(t *testing.T) {
	for _, policy := range []Policy{LeastRequest, PeakEWMA} {
		c := testCluster(t, policy, 1, 1)
		busy := c.endpoints[0]
		if policy == LeastRequest {
			busy.inflight.Store(100)
		} else {
			busy.observe(time.Second, false)
			c.endpoints[1].observe(time.Millisecond, false)
		}
		if got := shares(c, 1000); got[busy.addr] > 100 {
			t.Errorf("%s: the loaded endpoint got %d of 1000", policy, got[busy.addr])
		}
	}
}

func TestRingIsStable(t *testing.T) {
	c := testCluster(t, RingHash, 1, 1, 1, 1, 1)
	before := map[int]string{}
	for i := range 1000 {
		before[i] = c.pick(hashString(fmt.Sprint(i)), true, nil).addr
	}
	gone := c.endpoints[2]
	gone.unhealthy.Store(true)
	c.rebuild()
	for i := range 1000 {
		now := c.pick(hashString(fmt.Sprint(i)), true, nil).addr
		if before[i] != gone.addr && now != before[i] {
			t.Fatalf("key %d moved from %s to %s", i, before[i], now)
		}
		if now == gone.addr {
			t.Fatal("picked an unhealthy endpoint")
		}
	}
	// A key past the last point wraps around, and no key picks at random.
	if c.pick(^uint64(0), true, nil) == nil || c.pick(0, false, nil) == nil {
		t.Fatal("no endpoint")
	}
}

func TestPickTriedAndPanic(t *testing.T) {
	c := testCluster(t, RoundRobin, 1, 1, 1)
	a, b := c.endpoints[0], c.endpoints[1]
	for range 20 {
		if got := c.pick(0, false, []*endpoint{a, b}); got != c.endpoints[2] {
			t.Fatal("picked a tried endpoint")
		}
	}
	if c.pick(0, false, c.endpoints) == nil {
		t.Error("all tried: no endpoint")
	}
	for _, e := range c.endpoints[:2] {
		e.unhealthy.Store(true)
	}
	c.rebuild()
	if got := shares(c, 10); len(got) != 1 {
		t.Error(got)
	}
	c.cfg.PanicThreshold = 0.5
	c.rebuild()
	if got := shares(c, 30); len(got) != 3 {
		t.Error("panic mode should use every endpoint:", got)
	}
	c.cfg.PanicThreshold = 0
	c.endpoints[2].unhealthy.Store(true)
	c.rebuild()
	if c.pick(0, false, nil) != nil {
		t.Error("picked from nothing")
	}
}

func TestPickDoesNotAllocate(t *testing.T) {
	for _, policy := range []Policy{RoundRobin, Random, LeastRequest, PeakEWMA, RingHash} {
		c := testCluster(t, policy, 1, 2, 3)
		tried := []*endpoint{c.endpoints[0]}
		if n := testing.AllocsPerRun(100, func() { c.pick(1, true, nil); c.pick(2, true, tried) }); n != 0 {
			t.Errorf("%s: %v allocations", policy, n)
		}
	}
}
