// Package metrics provides Prometheus metrics for the ad exchange system.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// BidRequestsTotal counts incoming bid requests.
	BidRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "adx",
		Subsystem: "gateway",
		Name:      "bid_requests_total",
		Help:      "Total number of bid requests received.",
	}, []string{"ssp_id"})

	// BidResponsesTotal counts outgoing bid responses.
	BidResponsesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "adx",
		Subsystem: "gateway",
		Name:      "bid_responses_total",
		Help:      "Total number of bid responses sent.",
	}, []string{"ssp_id", "status"})

	// BidLatency measures end-to-end bid latency.
	BidLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "adx",
		Subsystem: "bidder",
		Name:      "bid_latency_seconds",
		Help:      "End-to-end bid processing latency in seconds.",
		Buckets:   []float64{0.001, 0.005, 0.010, 0.020, 0.030, 0.050, 0.100, 0.200},
	}, []string{"stage"})

	// TargetingCandidates tracks how many ads pass targeting per request.
	TargetingCandidates = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: "adx",
		Subsystem: "targeting",
		Name:      "candidates_per_request",
		Help:      "Number of candidate ads returned by targeting engine per request.",
		Buckets:   prometheus.LinearBuckets(0, 10, 25),
	})

	// AuctionWinsTotal counts auction wins.
	AuctionWinsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "adx",
		Subsystem: "auction",
		Name:      "wins_total",
		Help:      "Total number of auction wins.",
	}, []string{"auction_type"})

	// ClearingPrice tracks the distribution of clearing prices (CPM in micros).
	ClearingPrice = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: "adx",
		Subsystem: "auction",
		Name:      "clearing_price_micros",
		Help:      "Distribution of auction clearing prices in micros (1 = $0.000001 CPM).",
		Buckets:   prometheus.ExponentialBuckets(100, 2, 20),
	})

	// BudgetThrottleTotal counts requests blocked by budget control.
	BudgetThrottleTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "adx",
		Subsystem: "budget",
		Name:      "throttle_total",
		Help:      "Total number of bids blocked due to budget exhaustion.",
	}, []string{"campaign_id"})

	// FreqCapBlockedTotal counts requests blocked by frequency capping.
	FreqCapBlockedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "adx",
		Subsystem: "freq_cap",
		Name:      "blocked_total",
		Help:      "Total number of bids blocked due to frequency cap.",
	}, []string{"ad_id"})

	// CacheHitTotal counts cache hits and misses.
	CacheHitTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "adx",
		Subsystem: "cache",
		Name:      "operations_total",
		Help:      "Cache operations by type and result.",
	}, []string{"cache", "operation", "result"})

	// GoroutinePoolUsage tracks goroutine pool utilization.
	GoroutinePoolUsage = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "adx",
		Subsystem: "pool",
		Name:      "running_goroutines",
		Help:      "Number of goroutines currently running in the pool.",
	}, []string{"pool"})

	// ErrorsTotal counts errors by component and type.
	ErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "adx",
		Name:      "errors_total",
		Help:      "Total errors by component and error type.",
	}, []string{"component", "error_type"})

	// CircuitBreakerState tracks circuit breaker state changes.
	CircuitBreakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "adx",
		Name:      "circuit_breaker_state",
		Help:      "Circuit breaker state: 0=closed, 1=open, 2=half-open.",
	}, []string{"name"})
)
