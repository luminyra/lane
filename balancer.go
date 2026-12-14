package lane

import (
	"cmp"
	"math/rand/v2"
	"slices"
)

// pickset is an immutable view of the endpoints a cluster may use now. The
// cluster builds a new one when membership, health or ejection changes, so
// that picking one never allocates or skews toward the neighbors of an
// endpoint that is out.
type pickset struct {
	eps []*endpoint
	// schedule is the order of weighted round robin, nil when all weights
	// are equal.
	schedule []uint32
	cum      []uint64    // cumulative weights, for weighted random picks
	ring     []ringPoint // for ring_hash
	expiry   int64       // when the next ejection ends, or 0
}

type ringPoint struct {
	hash uint64
	ep   *endpoint
}

const (
	maxSchedule   = 1 << 14
	pointsPerEP   = 160
	maxRingPoints = 1 << 17
)

func newPickset(eps []*endpoint, policy Policy) *pickset {
	s := &pickset{eps: eps}
	if len(eps) == 0 {
		return s
	}
	weights := make([]uint64, len(eps))
	var total, common uint64
	equal := true
	for i, e := range eps {
		weights[i] = uint64(e.weight.Load())
		total += weights[i]
		common = gcd(common, weights[i])
		equal = equal && weights[i] == weights[0]
	}
	s.cum = make([]uint64, len(eps))
	var sum uint64
	for i, w := range weights {
		sum += w
		s.cum[i] = sum
	}
	switch policy {
	case RingHash:
		s.ring = newRing(eps, weights, total)
	case "", RoundRobin:
		if !equal {
			s.schedule = smoothSchedule(weights, common, total)
		}
	}
	return s
}

func gcd(a, b uint64) uint64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// smoothSchedule interleaves endpoints in proportion to their weights, as
// nginx's smooth weighted round robin does.
func smoothSchedule(weights []uint64, common, total uint64) []uint32 {
	reduced := make([]int64, len(weights))
	var n int64
	for i, w := range weights {
		if total/common > maxSchedule {
			reduced[i] = max(1, int64(float64(w)/float64(total)*maxSchedule))
		} else {
			reduced[i] = int64(w / common)
		}
		n += reduced[i]
	}
	current := make([]int64, len(weights))
	schedule := make([]uint32, n)
	for k := range schedule {
		best := 0
		for i, w := range reduced {
			current[i] += w
			if current[i] > current[best] {
				best = i
			}
		}
		current[best] -= n
		schedule[k] = uint32(best)
	}
	return schedule
}

// newRing places points for each endpoint in proportion to its weight. An
// endpoint's points depend only on its address, so that removing one moves
// only the keys it had.
func newRing(eps []*endpoint, weights []uint64, total uint64) []ringPoint {
	budget := float64(min(pointsPerEP*len(eps), maxRingPoints))
	ring := make([]ringPoint, 0, int(budget)+len(eps))
	// Points per unit of weight are fixed by the average weight.
	for i, e := range eps {
		n := max(1, int(float64(weights[i])/float64(total)*budget))
		h := hashString(e.addr)
		for j := range n {
			ring = append(ring, ringPoint{mix(h + uint64(j)*0x9e3779b97f4a7c15), e})
		}
	}
	slices.SortFunc(ring, func(a, b ringPoint) int {
		return cmp.Or(cmp.Compare(a.hash, b.hash), cmp.Compare(a.ep.addr, b.ep.addr))
	})
	return ring
}

// hashString is 64-bit FNV-1a with a final mix. It is fixed, so that every
// replica of a gateway sends a key to the same endpoint.
func hashString(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return mix(h)
}

func mix(h uint64) uint64 {
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ h>>31
}

// random picks an endpoint with probability proportional to its weight.
func (s *pickset) random() *endpoint {
	n := rand.Uint64N(s.cum[len(s.cum)-1])
	i, _ := slices.BinarySearch(s.cum, n+1)
	return s.eps[i]
}

func (s *pickset) lookup(key uint64) *endpoint {
	i, _ := slices.BinarySearchFunc(s.ring, key, func(p ringPoint, k uint64) int { return cmp.Compare(p.hash, k) })
	if i == len(s.ring) {
		i = 0
	}
	return s.ring[i].ep
}

// choose picks an endpoint of a non-empty set by the cluster's policy.
func (c *cluster) choose(s *pickset, key uint64, hasKey bool) *endpoint {
	if len(s.eps) == 1 {
		return s.eps[0]
	}
	switch c.cfg.LoadBalancing.Policy {
	case Random:
		return s.random()
	case RingHash:
		if hasKey {
			return s.lookup(key)
		}
		return s.random()
	case LeastRequest, PeakEWMA:
		a := s.random()
		b := s.random()
		// Draw again rather than compare an endpoint with itself.
		for i := 0; a == b && i < 4; i++ {
			b = s.random()
		}
		if a.cost() > b.cost() {
			return b
		}
		return a
	}
	n := c.next.Add(1)
	if s.schedule != nil {
		return s.eps[s.schedule[n%uint64(len(s.schedule))]]
	}
	return s.eps[n%uint64(len(s.eps))]
}

// cost is the load of an endpoint relative to its weight, weighted by its
// latency when the cluster tracks one.
func (e *endpoint) cost() float64 {
	cost := float64(e.inflight.Load()+1) / float64(e.weight.Load())
	if e.ewma != nil {
		cost *= float64(e.ewma.Value() + 1)
	}
	return cost
}

// pick returns an endpoint, by the cluster's policy for a first attempt and,
// for a retry, one at random that is not in tried, which leaves the policy's
// rotation alone. It returns nil when the cluster has none to use.
func (c *cluster) pick(key uint64, hasKey bool, tried []*endpoint) *endpoint {
	s := c.set.Load()
	if s.expiry != 0 && c.now() >= s.expiry {
		c.rebuild()
		s = c.set.Load()
	}
	if len(s.eps) == 0 {
		return nil
	}
	if len(tried) == 0 {
		return c.choose(s, key, hasKey)
	}
	for range 3 {
		if e := s.random(); !slices.Contains(tried, e) {
			return e
		}
	}
	start := rand.IntN(len(s.eps))
	for i := range s.eps {
		if e := s.eps[(start+i)%len(s.eps)]; !slices.Contains(tried, e) {
			return e
		}
	}
	return s.random() // all tried: go round again
}
