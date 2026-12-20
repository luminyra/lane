package lane

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"
)

// dialAttempts is how many endpoints Dial tries before it gives up.
const dialAttempts = 3

// Dial connects to an endpoint of a cluster, for traffic that is not HTTP. The
// cluster's balancer chooses the endpoint, key keeping a caller on one with
// ring_hash, and another is tried when a connection cannot be made. A cluster
// that uses TLS completes the handshake. The connection counts towards the
// cluster's MaxRequests and the endpoint's load until it is closed.
func (p *Proxy) Dial(ctx context.Context, cluster, key string) (net.Conn, error) {
	s := p.current.Load()
	if s == nil {
		return nil, errors.New("lane: not ready")
	}
	c := s.clusters[cluster]
	if c == nil {
		return nil, fmt.Errorf("lane: no cluster %q", cluster)
	}
	if !c.acquire() {
		return nil, fmt.Errorf("lane: cluster %q is at its connection limit", cluster)
	}
	var tried []*endpoint
	err := fmt.Errorf("lane: cluster %q has no endpoint available", cluster)
	for range dialAttempts {
		ep := c.pick(hashString(key), key != "", tried)
		if ep == nil {
			break
		}
		tried = append(tried, ep)
		ep.inflight.Add(1)
		start := time.Now()
		conn, dialErr := c.dial(ctx, ep.addr)
		if dialErr == nil {
			ep.observe(time.Since(start), false)
			c.record(ep, false)
			return &clusterConn{Conn: conn, release: sync.OnceFunc(func() {
				ep.inflight.Add(-1)
				c.release()
			})}, nil
		}
		ep.inflight.Add(-1)
		if ctx.Err() != nil {
			err = context.Cause(ctx)
			break
		}
		ep.observe(time.Since(start), true)
		c.record(ep, true)
		err = fmt.Errorf("lane: cluster %q: %w", cluster, dialErr)
	}
	c.release()
	return nil, err
}

// dial connects to address as the cluster's transport would.
func (c *cluster) dial(ctx context.Context, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, cmp.Or(c.cfg.Connection.ConnectTimeout, defaultConnectTimeout))
	defer cancel()
	conn, err := (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext(ctx, "tcp", address)
	if err != nil || c.scheme != "https" {
		return conn, err
	}
	cfg := c.tlsConfig.Clone()
	cfg.NextProtos = nil // what follows is not HTTP
	if cfg.ServerName == "" {
		cfg.ServerName, _, _ = net.SplitHostPort(address)
	}
	secured := tls.Client(conn, cfg)
	if err := secured.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return secured, nil
}

// clusterConn is a connection of Dial.
type clusterConn struct {
	net.Conn
	release func()
}

func (c *clusterConn) Close() error {
	defer c.release()
	return c.Conn.Close()
}

// CloseWrite ends the sending side, where the connection can.
func (c *clusterConn) CloseWrite() error {
	if w, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return w.CloseWrite()
	}
	return errors.ErrUnsupported
}
