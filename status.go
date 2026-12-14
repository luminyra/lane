package lane

import (
	"cmp"
	"slices"
	"time"
)

// Status describes the clusters of the configuration in use, for an
// administration API.
type Status struct {
	Clusters []ClusterStatus `json:"clusters"`
}

// ClusterStatus describes a cluster.
type ClusterStatus struct {
	Name     string   `json:"name"`
	Protocol Protocol `json:"protocol"`
	Policy   Policy   `json:"policy"`
	// Inflight is the number of requests being proxied to the cluster.
	Inflight  int64            `json:"inflight"`
	Endpoints []EndpointStatus `json:"endpoints"`
}

// EndpointStatus describes an endpoint.
type EndpointStatus struct {
	Address string `json:"address"`
	Weight  uint32 `json:"weight"`
	Zone    string `json:"zone,omitempty"`
	// Healthy reports the outcome of active health checks; it is true
	// without them.
	Healthy bool `json:"healthy"`
	// Ejected reports passive outlier ejection.
	Ejected  bool  `json:"ejected"`
	Inflight int64 `json:"inflight"`
	// Latency is the peak EWMA of a peak_ewma cluster, in nanoseconds.
	Latency time.Duration `json:"latency,omitempty"`
}

// Status returns the current state of every cluster, sorted by name.
func (p *Proxy) Status() Status {
	var s Status
	snap := p.current.Load()
	if snap == nil {
		return s
	}
	for _, c := range snap.clusters {
		cs := ClusterStatus{
			Name:     c.cfg.Name,
			Protocol: orDefault(c.cfg.Protocol, HTTP1),
			Policy:   orDefault(c.cfg.LoadBalancing.Policy, RoundRobin),
			Inflight: c.inflight.Load(),
		}
		c.mu.Lock()
		now := c.now()
		for _, e := range c.endpoints {
			es := EndpointStatus{
				Address: e.addr, Weight: e.weight.Load(), Zone: e.zone,
				Healthy: !e.unhealthy.Load(), Ejected: e.ejectedUntil.Load() > now,
				Inflight: e.inflight.Load(),
			}
			if e.ewma != nil {
				es.Latency = e.ewma.Value()
			}
			cs.Endpoints = append(cs.Endpoints, es)
		}
		c.mu.Unlock()
		s.Clusters = append(s.Clusters, cs)
	}
	slices.SortFunc(s.Clusters, func(a, b ClusterStatus) int { return cmp.Compare(a.Name, b.Name) })
	return s
}
