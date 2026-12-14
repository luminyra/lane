package lane

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/disc"
	"github.com/luminyra/resil"
)

// cluster is the running state of a Cluster: connection pools, endpoints,
// health and balancer. A reload that leaves a cluster's configuration
// unchanged keeps it.
type cluster struct {
	cfg    Cluster
	scheme string
	// transport speaks the cluster's protocol. upgrade is an HTTP/1.1
	// transport for protocol upgrades, the same one for an http1 cluster.
	transport, upgrade *http.Transport
	tlsConfig          *tls.Config // nil without TLS
	logger             *slog.Logger
	budget             *resil.RetryBudget
	detector           *resil.OutlierDetector[*endpoint]
	discoverer         disc.Discoverer
	start              time.Time
	hashHeader         string // canonical

	inflight atomic.Int64
	retired  atomic.Bool
	next     atomic.Uint64 // round robin position
	set      atomic.Pointer[pickset]

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	ready  chan struct{} // closed once the endpoints are known

	mu        sync.Mutex // guards endpoints and builds picksets
	endpoints []*endpoint
	readied   bool
}

// endpoint is one backend address and what is known about it.
type endpoint struct {
	addr         string
	zone         string // guarded by cluster.mu
	weight       atomic.Uint32
	inflight     atomic.Int64
	unhealthy    atomic.Bool
	removed      atomic.Bool
	ejectedUntil atomic.Int64 // on the cluster's clock, or 0
	ewma         *resil.PeakEWMA
	cancel       context.CancelFunc // stops the health checks
}

const (
	defaultConnectTimeout = 5 * time.Second
	defaultIdleTimeout    = 90 * time.Second
	defaultIdlePerHost    = 1024
	// failurePenalty is the least latency a failed request counts as, so
	// that an endpoint that fails fast does not look fast.
	failurePenalty = time.Second
)

// newCluster builds a cluster from a validated configuration without
// starting anything.
func newCluster(cfg Cluster, tlsConfig *tls.Config, discoverer disc.Discoverer, logger *slog.Logger) *cluster {
	c := &cluster{
		cfg:        cfg,
		scheme:     "http",
		logger:     logger.With(slog.String("cluster", cfg.Name)),
		discoverer: discoverer,
		start:      time.Now(),
		ready:      make(chan struct{}),
		hashHeader: http.CanonicalHeaderKey(cfg.LoadBalancing.HashHeader),
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	// Validated, so the constructors cannot fail.
	c.budget, _ = resil.NewRetryBudget(budgetConfig(cfg.RetryBudget))
	if cfg.Outlier != nil {
		oc := outlierConfig(cfg.Outlier)
		oc.OnEject = c.ejected
		c.detector, _ = resil.NewOutlierDetector(oc)
	}
	if cfg.TLS || cfg.Protocol == H2 || tlsConfig != nil {
		c.scheme = "https"
		if tlsConfig == nil {
			tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		} else {
			tlsConfig = tlsConfig.Clone()
		}
		if cfg.ServerName != "" {
			tlsConfig.ServerName = cfg.ServerName
		}
	}
	c.tlsConfig = tlsConfig
	var protocols http.Protocols
	switch cfg.Protocol {
	case H2:
		protocols.SetHTTP2(true)
	case H2C:
		protocols.SetUnencryptedHTTP2(true)
	default:
		protocols.SetHTTP1(true)
	}
	c.transport = newTransport(cfg.Connection, protocols, tlsConfig)
	c.upgrade = c.transport
	if cfg.Protocol == H2 || cfg.Protocol == H2C {
		var h1 http.Protocols
		h1.SetHTTP1(true)
		c.upgrade = newTransport(cfg.Connection, h1, tlsConfig)
	}
	c.set.Store(&pickset{})
	return c
}

func newTransport(cfg Connection, protocols http.Protocols, tlsConfig *tls.Config) *http.Transport {
	connect := orDefault(cfg.ConnectTimeout, defaultConnectTimeout)
	if tlsConfig != nil {
		tlsConfig = tlsConfig.Clone() // the transport adds its ALPN protocols
	}
	return &http.Transport{
		DialContext:           (&net.Dialer{Timeout: connect, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:       tlsConfig,
		TLSHandshakeTimeout:   connect,
		Protocols:             &protocols,
		MaxIdleConnsPerHost:   orDefault(cfg.MaxIdlePerEndpoint, defaultIdlePerHost),
		MaxConnsPerHost:       cfg.MaxPerEndpoint,
		IdleConnTimeout:       orDefault(cfg.IdleTimeout, defaultIdleTimeout),
		ExpectContinueTimeout: time.Second,
		// The client's Accept-Encoding and the upstream's body pass through.
		DisableCompression: true,
		ReadBufferSize:     32 << 10,
		WriteBufferSize:    32 << 10,
		// Find dead HTTP/2 connections that carry long, quiet streams.
		HTTP2: &http.HTTP2Config{SendPingTimeout: 30 * time.Second, PingTimeout: 15 * time.Second},
	}
}

func orDefault[T comparable](v, def T) T {
	var zero T
	if v == zero {
		return def
	}
	return v
}

// run starts discovery and health checks. old, which may be nil, is the
// cluster this one replaces; what is known about its endpoints is kept.
func (c *cluster) run(old *cluster) {
	var previous []disc.Instance
	health := map[string]bool{}
	if old != nil {
		old.mu.Lock()
		same := c.discoverer != nil && old.cfg.Discovery != nil && *old.cfg.Discovery == *c.cfg.Discovery
		for _, e := range old.endpoints {
			health[e.addr] = e.unhealthy.Load()
			if same {
				previous = append(previous, disc.Instance{Addr: e.addr, Weight: e.weight.Load(), Zone: e.zone})
			}
		}
		old.mu.Unlock()
		if c.cfg.HealthCheck == nil {
			health = nil
		}
	}
	if c.discoverer == nil {
		instances := make([]disc.Instance, len(c.cfg.Endpoints))
		for i, e := range c.cfg.Endpoints {
			instances[i] = disc.Instance{Addr: e.Address, Weight: e.Weight, Zone: e.Zone}
		}
		c.update(instances, health)
		return
	}
	if len(previous) > 0 {
		c.update(previous, health)
	}
	c.wg.Go(func() {
		_ = disc.Follow(c.ctx, c.discoverer, c.cfg.Discovery.Service, disc.FollowConfig{Logger: c.logger},
			func(instances []disc.Instance) { c.update(instances, health) })
	})
}

// update replaces the endpoints, keeping those that stay. unhealthy seeds the
// health of new ones.
func (c *cluster) update(instances []disc.Instance, unhealthy map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil {
		return
	}
	known := make(map[string]*endpoint, len(c.endpoints))
	for _, e := range c.endpoints {
		known[e.addr] = e
	}
	next := make([]*endpoint, 0, len(instances))
	added := map[string]*endpoint{}
	for _, in := range instances {
		if in.Addr == "" || added[in.Addr] != nil {
			continue
		}
		e := known[in.Addr]
		fresh := e == nil
		if fresh {
			e = &endpoint{addr: in.Addr}
			e.unhealthy.Store(unhealthy[in.Addr])
			if c.cfg.LoadBalancing.Policy == PeakEWMA {
				e.ewma, _ = resil.NewPeakEWMA(resil.PeakEWMAConfig{})
			}
		}
		delete(known, in.Addr)
		e.weight.Store(min(in.EffectiveWeight(), 1<<20))
		e.zone = in.Zone
		added[in.Addr] = e
		next = append(next, e)
		if fresh {
			if c.detector != nil {
				c.detector.Add(e)
			}
			c.check(e)
		}
	}
	for _, e := range known {
		e.removed.Store(true)
		if e.cancel != nil {
			e.cancel()
		}
		if c.detector != nil {
			c.detector.Remove(e)
		}
	}
	c.endpoints = next
	c.rebuildLocked()
	if !c.readied {
		c.readied = true
		close(c.ready)
	}
}

func (c *cluster) rebuild() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rebuildLocked()
}

// rebuildLocked publishes the endpoints that are healthy and not ejected, or
// all of them below the panic threshold.
func (c *cluster) rebuildLocked() {
	now := c.now()
	var expiry int64
	available := make([]*endpoint, 0, len(c.endpoints))
	for _, e := range c.endpoints {
		if until := e.ejectedUntil.Load(); until > now {
			if expiry == 0 || until < expiry {
				expiry = until
			}
			continue
		}
		if !e.unhealthy.Load() {
			available = append(available, e)
		}
	}
	if float64(len(available)) < c.cfg.PanicThreshold*float64(len(c.endpoints)) {
		available = slices.Clone(c.endpoints)
	}
	s := newPickset(available, c.cfg.LoadBalancing.Policy)
	s.expiry = expiry
	c.set.Store(s)
}

// now is the cluster's monotonic clock, never zero.
func (c *cluster) now() int64 { return int64(time.Since(c.start)) + 1 }

func (c *cluster) ejected(e *endpoint, d time.Duration) {
	c.logger.Warn("lane: endpoint ejected", slog.String("endpoint", e.addr), slog.Duration("for", d))
	e.ejectedUntil.Store(c.now() + int64(d))
	c.rebuild()
}

// record reports the outcome of a request to e, for outlier detection.
func (c *cluster) record(e *endpoint, failed bool) {
	if c.detector == nil || e.removed.Load() {
		return
	}
	if failed {
		c.detector.Failure(e)
	} else {
		c.detector.Success(e)
	}
}

// observe records the latency of a request to e, for peak_ewma.
func (e *endpoint) observe(d time.Duration, failed bool) {
	if e.ewma == nil {
		return
	}
	if failed {
		d = max(d, failurePenalty)
	}
	e.ewma.Observe(d)
}

// acquire counts a request in flight, or reports false at MaxRequests.
func (c *cluster) acquire() bool {
	n := c.inflight.Add(1)
	if c.cfg.MaxRequests > 0 && n > int64(c.cfg.MaxRequests) {
		c.release()
		return false
	}
	return true
}

func (c *cluster) release() {
	if c.inflight.Add(-1) == 0 && c.retired.Load() {
		c.closeIdle()
	}
}

func (c *cluster) closeIdle() {
	c.transport.CloseIdleConnections()
	c.upgrade.CloseIdleConnections()
}

// retire stops discovery and health checks. Requests in flight keep using the
// cluster, and its pooled connections close after the last of them.
func (c *cluster) retire() {
	c.mu.Lock()
	c.cancel()
	c.mu.Unlock()
	c.retired.Store(true)
}

// drain waits for the goroutines of a retired cluster.
func (c *cluster) drain() {
	c.wg.Wait()
	if c.inflight.Load() == 0 {
		c.closeIdle()
	}
}
