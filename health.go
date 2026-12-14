package lane

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"time"
)

const (
	defaultHealthInterval = 10 * time.Second
	defaultHealthTimeout  = 2 * time.Second
	defaultUnhealthy      = 3
	defaultHealthy        = 2
	grpcHealthPath        = "/grpc.health.v1.Health/Check"
	grpcServing           = 1
)

// check starts the health checks of e. c.mu must be held.
func (c *cluster) check(e *endpoint) {
	h := c.cfg.HealthCheck
	if h == nil {
		return
	}
	ctx, cancel := context.WithCancel(c.ctx)
	e.cancel = cancel
	c.wg.Go(func() {
		interval := orDefault(h.Interval, defaultHealthInterval)
		var passes, failures int
		for first := true; ; first = false {
			err := c.probe(ctx, h, e.addr)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				passes, failures = passes+1, 0
				if e.unhealthy.Load() && (first || passes >= orDefault(h.HealthyThreshold, defaultHealthy)) {
					c.logger.Info("lane: endpoint healthy", slog.String("endpoint", e.addr))
					e.unhealthy.Store(false)
					c.rebuild()
				}
			} else {
				passes, failures = 0, failures+1
				if !e.unhealthy.Load() && (first || failures >= orDefault(h.UnhealthyThreshold, defaultUnhealthy)) {
					c.logger.Warn("lane: endpoint unhealthy", slog.String("endpoint", e.addr), slog.Any("error", err))
					e.unhealthy.Store(true)
					c.rebuild()
				}
			}
			// Spread the checks of many endpoints and proxies.
			timer := time.NewTimer(interval - rand.N(interval/10+1))
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	})
}

// probe runs one health check of addr.
func (c *cluster) probe(ctx context.Context, h *HealthCheck, addr string) error {
	ctx, cancel := context.WithTimeout(ctx, orDefault(h.Timeout, defaultHealthTimeout))
	defer cancel()
	req := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Scheme: c.scheme, Host: addr, Path: orDefault(h.Path, "/healthz")},
		Host:   h.Host,
		Header: http.Header{"User-Agent": {"lane-health-check"}},
	}
	grpc := h.Type == GRPCCheck
	if grpc {
		body := healthRequest(h.Service)
		req.Method, req.URL.Path = http.MethodPost, grpcHealthPath
		req.Header.Set("Content-Type", "application/grpc")
		req.Header.Set("Te", "trailers")
		req.Body = io.NopCloser(bytes.NewReader(body))
		req.ContentLength = int64(len(body))
	}
	res, err := c.transport.RoundTrip(req.WithContext(ctx))
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	if err != nil {
		return err
	}
	if !grpc {
		if res.StatusCode < 200 || res.StatusCode > 299 {
			return fmt.Errorf("status %d", res.StatusCode)
		}
		return nil
	}
	status := res.Trailer.Get("Grpc-Status")
	if status == "" {
		status = res.Header.Get("Grpc-Status")
	}
	if res.StatusCode != http.StatusOK || status != "0" {
		return fmt.Errorf("status %d, grpc-status %q", res.StatusCode, status)
	}
	serving, err := healthResponse(body)
	if err != nil {
		return err
	}
	if serving != grpcServing {
		return fmt.Errorf("serving status %d", serving)
	}
	return nil
}

// healthRequest encodes a framed grpc.health.v1.HealthCheckRequest, whose
// only field is the service name, a string numbered 1.
func healthRequest(service string) []byte {
	var msg []byte
	if service != "" {
		msg = binary.AppendUvarint([]byte{1<<3 | 2}, uint64(len(service)))
		msg = append(msg, service...)
	}
	frame := binary.BigEndian.AppendUint32([]byte{0}, uint32(len(msg)))
	return append(frame, msg...)
}

var errHealthResponse = errors.New("malformed health response")

// healthResponse returns the status, field 1, of a framed
// grpc.health.v1.HealthCheckResponse, skipping fields it does not know.
func healthResponse(frame []byte) (uint64, error) {
	if len(frame) < 5 || frame[0] != 0 || uint64(binary.BigEndian.Uint32(frame[1:5])) != uint64(len(frame)-5) {
		return 0, errHealthResponse
	}
	var status uint64
	for msg := frame[5:]; len(msg) > 0; {
		tag, n := binary.Uvarint(msg)
		if n <= 0 {
			return 0, errHealthResponse
		}
		msg = msg[n:]
		size := 0
		switch tag & 7 {
		case 0: // varint
			v, n := binary.Uvarint(msg)
			if n <= 0 {
				return 0, errHealthResponse
			}
			if tag>>3 == 1 {
				status = v
			}
			size = n
		case 1: // 64-bit
			size = 8
		case 2: // length-delimited
			v, n := binary.Uvarint(msg)
			if n <= 0 || v > uint64(len(msg)-n) {
				return 0, errHealthResponse
			}
			size = n + int(v)
		case 5: // 32-bit
			size = 4
		default:
			return 0, errHealthResponse
		}
		if size > len(msg) {
			return 0, errHealthResponse
		}
		msg = msg[size:]
	}
	return status, nil
}
