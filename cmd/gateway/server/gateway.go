// Package server implements the fasthttp-based API Gateway for the ad exchange.
package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/open-adx/adx/internal/config"
	"github.com/open-adx/adx/internal/metrics"
	"github.com/open-adx/adx/pkg/consistent"
	"github.com/open-adx/adx/pkg/openrtb"
	"github.com/sony/gobreaker"
	"github.com/valyala/fasthttp"
	"go.uber.org/zap"
)

// Gateway is the main API Gateway server.
// It accepts OpenRTB bid requests from SSPs, applies rate limiting and circuit
// breaking, then routes each request to the appropriate Bidder node.
type Gateway struct {
	cfg        *config.Config
	server     *fasthttp.Server
	ring       *consistent.Ring
	limiters   sync.Map // map[sspID]*tokenBucket
	breakers   sync.Map // map[bidderAddr]*gobreaker.CircuitBreaker
	httpClient *fasthttp.Client
	logger     *zap.Logger

	// Atomic counters for lock-free rate tracking.
	requestsInFlight int64
}

// tokenBucket implements a simple per-SSP rate limiter using atomic operations.
type tokenBucket struct {
	tokens    int64 // current token count (atomic)
	capacity  int64 // max tokens
	lastRefill int64 // unix nano of last refill (atomic)
	ratePerNs float64 // tokens added per nanosecond
}

func newTokenBucket(ratePerSecond int64) *tokenBucket {
	return &tokenBucket{
		tokens:    ratePerSecond,
		capacity:  ratePerSecond,
		lastRefill: time.Now().UnixNano(),
		ratePerNs: float64(ratePerSecond) / 1e9,
	}
}

// Allow returns true if a token is available, consuming it atomically.
func (tb *tokenBucket) Allow() bool {
	now := time.Now().UnixNano()

	// Refill tokens based on elapsed time since last refill.
	last := atomic.LoadInt64(&tb.lastRefill)
	elapsed := now - last
	if elapsed > 0 {
		tokensToAdd := int64(float64(elapsed) * tb.ratePerNs)
		if tokensToAdd > 0 && atomic.CompareAndSwapInt64(&tb.lastRefill, last, now) {
			for {
				current := atomic.LoadInt64(&tb.tokens)
				newTokens := current + tokensToAdd
				if newTokens > tb.capacity {
					newTokens = tb.capacity
				}
				if atomic.CompareAndSwapInt64(&tb.tokens, current, newTokens) {
					break
				}
			}
		}
	}

	// Try to consume one token.
	for {
		current := atomic.LoadInt64(&tb.tokens)
		if current <= 0 {
			return false
		}
		if atomic.CompareAndSwapInt64(&tb.tokens, current, current-1) {
			return true
		}
	}
}

// NewGateway creates and configures the API Gateway.
func NewGateway(cfg *config.Config) (*Gateway, error) {
	logger, err := zap.NewProduction()
	if err != nil {
		return nil, fmt.Errorf("failed to create logger: %w", err)
	}

	ring := consistent.New(150)

	// In production these would be discovered from etcd/service registry.
	// Seed with a placeholder bidder address for demonstration.
	ring.AddNode("bidder-0:8081")

	gw := &Gateway{
		cfg:    cfg,
		ring:   ring,
		logger: logger,
		httpClient: &fasthttp.Client{
			MaxConnsPerHost:     4096,
			ReadTimeout:         time.Duration(cfg.Bidder.BidTimeoutMs) * time.Millisecond,
			WriteTimeout:        time.Duration(cfg.Bidder.BidTimeoutMs) * time.Millisecond,
			MaxIdleConnDuration: 30 * time.Second,
			// Disable compression for latency-critical path.
			DisableHeaderNamesNormalizing: true,
		},
	}

	gw.server = &fasthttp.Server{
		Handler:            gw.handleRequest,
		Name:               "adx-gateway",
		ReadTimeout:        time.Duration(cfg.Gateway.ReadTimeout) * time.Millisecond,
		WriteTimeout:       time.Duration(cfg.Gateway.WriteTimeout) * time.Millisecond,
		MaxConnsPerIP:      cfg.Gateway.MaxConnsPerIP,
		MaxRequestBodySize: cfg.Gateway.MaxRequestBody,
		// Reduce allocations: reuse goroutines aggressively.
		Concurrency: 262144,
		// Disable default server header for security.
		NoDefaultServerHeader: true,
		NoDefaultDate:         true,
		// Log only errors, not every request, to avoid I/O bottleneck.
		LogAllErrors:             false,
		DisableHeaderNamesNormalizing: true,
	}

	return gw, nil
}

// ListenAndServe starts the gateway server.
func (gw *Gateway) ListenAndServe() error {
	return gw.server.ListenAndServe(gw.cfg.Gateway.ListenAddr)
}

// Shutdown gracefully stops the server.
func (gw *Gateway) Shutdown() error {
	return gw.server.Shutdown()
}

// handleRequest is the main fasthttp request handler.
// Critical path: must be as lean as possible to stay under 2ms.
func (gw *Gateway) handleRequest(ctx *fasthttp.RequestCtx) {
	path := string(ctx.Path())

	switch {
	case bytes.Equal(ctx.Method(), []byte("POST")) && path == "/v1/bid":
		gw.handleBidRequest(ctx)
	case path == "/health":
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.SetBodyString(`{"status":"ok"}`)
	default:
		ctx.SetStatusCode(fasthttp.StatusNotFound)
	}
}

// handleBidRequest processes an OpenRTB bid request.
func (gw *Gateway) handleBidRequest(ctx *fasthttp.RequestCtx) {
	start := time.Now()

	// Extract SSP ID from header for per-SSP rate limiting.
	sspID := string(ctx.Request.Header.Peek("X-SSP-ID"))
	if sspID == "" {
		ctx.SetStatusCode(fasthttp.StatusBadRequest)
		metrics.BidResponsesTotal.WithLabelValues("unknown", "bad_request").Inc()
		return
	}

	metrics.BidRequestsTotal.WithLabelValues(sspID).Inc()

	// Per-SSP token bucket rate limiting.
	if !gw.allowSSP(sspID) {
		ctx.SetStatusCode(http.StatusTooManyRequests)
		metrics.BidResponsesTotal.WithLabelValues(sspID, "rate_limited").Inc()
		return
	}

	// Parse BidRequest using pooled object to minimize allocations.
	req := openrtb.AcquireBidRequest()
	defer openrtb.ReleaseBidRequest(req)

	if err := json.Unmarshal(ctx.Request.Body(), req); err != nil {
		ctx.SetStatusCode(fasthttp.StatusBadRequest)
		metrics.ErrorsTotal.WithLabelValues("gateway", "parse_error").Inc()
		return
	}

	if len(req.Imp) == 0 {
		ctx.SetStatusCode(fasthttp.StatusBadRequest)
		metrics.BidResponsesTotal.WithLabelValues(sspID, "no_impression").Inc()
		return
	}

	// Route to Bidder node using consistent hashing on the request ID.
	// This ensures the same SSP/campaign combination hits the same bidder,
	// improving local cache hit rates.
	routingKey := req.ID
	if req.User != nil && req.User.ID != "" {
		routingKey = req.User.ID
	}

	bidderAddr, ok := gw.ring.Get(routingKey)
	if !ok {
		ctx.SetStatusCode(fasthttp.StatusServiceUnavailable)
		metrics.BidResponsesTotal.WithLabelValues(sspID, "no_bidder").Inc()
		return
	}

	// Forward to bidder with circuit breaker protection.
	resp, err := gw.forwardToBidder(bidderAddr, ctx.Request.Body())
	if err != nil {
		ctx.SetStatusCode(fasthttp.StatusNoContent) // No bid on error
		metrics.BidResponsesTotal.WithLabelValues(sspID, "bidder_error").Inc()
		metrics.ErrorsTotal.WithLabelValues("gateway", "bidder_forward_error").Inc()
		return
	}

	ctx.SetStatusCode(fasthttp.StatusOK)
	ctx.SetContentType("application/json")
	ctx.SetBody(resp)

	metrics.BidResponsesTotal.WithLabelValues(sspID, "ok").Inc()
	metrics.BidLatency.WithLabelValues("gateway").Observe(time.Since(start).Seconds())
}

// allowSSP checks whether the given SSP has available rate limit tokens.
func (gw *Gateway) allowSSP(sspID string) bool {
	val, _ := gw.limiters.LoadOrStore(sspID, newTokenBucket(100_000))
	return val.(*tokenBucket).Allow()
}

// forwardToBidder proxies the bid request body to the selected Bidder node
// and returns the raw response body.
func (gw *Gateway) forwardToBidder(bidderAddr string, body []byte) ([]byte, error) {
	cb := gw.getCircuitBreaker(bidderAddr)

	result, err := cb.Execute(func() (interface{}, error) {
		req := fasthttp.AcquireRequest()
		resp := fasthttp.AcquireResponse()
		defer fasthttp.ReleaseRequest(req)
		defer fasthttp.ReleaseResponse(resp)

		req.Header.SetMethod("POST")
		req.Header.SetContentType("application/json")
		req.SetRequestURI(fmt.Sprintf("http://%s/v1/bid", bidderAddr))
		req.SetBody(body)

		if err := gw.httpClient.DoTimeout(req, resp, 50*time.Millisecond); err != nil {
			return nil, err
		}

		if resp.StatusCode() == fasthttp.StatusNoContent {
			return nil, nil
		}

		// Copy response body before releasing resp.
		respBody := make([]byte, len(resp.Body()))
		copy(respBody, resp.Body())
		return respBody, nil
	})

	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, nil
	}
	return result.([]byte), nil
}

// getCircuitBreaker returns (or creates) a circuit breaker for the given bidder address.
func (gw *Gateway) getCircuitBreaker(addr string) *gobreaker.CircuitBreaker {
	val, _ := gw.breakers.LoadOrStore(addr, gobreaker.NewCircuitBreaker(gobreaker.Settings{
		Name:        addr,
		MaxRequests: 5,
		Interval:    10 * time.Second,
		Timeout:     10 * time.Second,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			failureRatio := float64(counts.TotalFailures) / float64(counts.Requests)
			return counts.Requests >= 100 && failureRatio >= 0.5
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			stateVal := float64(to)
			metrics.CircuitBreakerState.WithLabelValues(name).Set(stateVal)
			gw.logger.Warn("circuit breaker state change",
				zap.String("bidder", name),
				zap.String("from", from.String()),
				zap.String("to", to.String()),
			)
		},
	}))
	return val.(*gobreaker.CircuitBreaker)
}

// AddBidder registers a new Bidder node into the routing ring.
// Called when a new Bidder registers with the service registry (etcd).
func (gw *Gateway) AddBidder(addr string) {
	gw.ring.AddNode(addr)
	gw.logger.Info("bidder added", zap.String("addr", addr))
}

// RemoveBidder deregisters a Bidder node from the routing ring.
// Called when a Bidder deregisters or fails health checks.
func (gw *Gateway) RemoveBidder(addr string) {
	gw.ring.RemoveNode(addr)
	gw.logger.Info("bidder removed", zap.String("addr", addr))
}
