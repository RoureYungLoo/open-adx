// Package main implements the Ad Exchange Bidder node.
// The Bidder is the core processing unit — it receives routed bid requests
// from the Gateway and executes the full targeting + auction pipeline.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/open-adx/adx/internal/config"
	"github.com/open-adx/adx/internal/metrics"
	"github.com/open-adx/adx/pkg/auction"
	"github.com/open-adx/adx/pkg/budget"
	"github.com/open-adx/adx/pkg/dmp"
	"github.com/open-adx/adx/pkg/frequency"
	"github.com/open-adx/adx/pkg/openrtb"
	"github.com/open-adx/adx/pkg/targeting"
	"github.com/panjf2000/ants/v2"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttpadaptor"
	"go.uber.org/zap"
)

func main() {
	// Pin all goroutines to OS threads to minimize scheduling jitter.
	runtime.GOMAXPROCS(runtime.NumCPU())

	cfg := config.Load()
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	rdb := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        cfg.Redis.Addrs,
		Password:     cfg.Redis.Password,
		PoolSize:     cfg.Redis.PoolSize,
		MinIdleConns: cfg.Redis.MinIdleConns,
		DialTimeout:  time.Duration(cfg.Redis.DialTimeoutMs) * time.Millisecond,
		ReadTimeout:  time.Duration(cfg.Redis.ReadTimeoutMs) * time.Millisecond,
		WriteTimeout: time.Duration(cfg.Redis.WriteTimeoutMs) * time.Millisecond,
	})

	nodeID := os.Getenv("NODE_ID")
	if nodeID == "" {
		nodeID = "bidder-0"
	}

	budgetCtrl, err := budget.NewController(&cfg.Budget, rdb, nodeID, logger)
	if err != nil {
		log.Fatalf("budget controller: %v", err)
	}

	freqCapper, err := frequency.NewCapper(&cfg.FreqCap, rdb, logger)
	if err != nil {
		log.Fatalf("freq capper: %v", err)
	}

	dmpClient := dmp.NewClient(&cfg.DMP, rdb, logger)
	targetEngine := targeting.NewEngine(cfg.Targeting.TopKCandidates)
	auctionEngine := auction.NewEngine(&cfg.Auction)

	bidder := &Bidder{
		cfg:          cfg,
		budget:       budgetCtrl,
		freq:         freqCapper,
		dmp:          dmpClient,
		targeting:    targetEngine,
		auction:      auctionEngine,
		logger:       logger,
	}

	// Worker pool: goroutine-per-request pattern with bounded pool.
	pool, err := ants.NewPool(cfg.Bidder.WorkerPoolSize,
		ants.WithNonblocking(true),
		ants.WithPanicHandler(func(i interface{}) {
			logger.Error("worker panic", zap.Any("panic", i))
			metrics.ErrorsTotal.WithLabelValues("bidder", "panic").Inc()
		}),
	)
	if err != nil {
		log.Fatalf("worker pool: %v", err)
	}
	defer pool.Release()
	bidder.pool = pool

	// Metrics endpoint.
	go func() {
		s := &fasthttp.Server{
			Handler: fasthttpadaptor.NewFastHTTPHandler(promhttp.Handler()),
		}
		s.ListenAndServe(":9091")
	}()

	server := &fasthttp.Server{
		Handler:                       bidder.handleRequest,
		Name:                          "adx-bidder",
		ReadTimeout:                   time.Duration(cfg.Bidder.BidTimeoutMs) * time.Millisecond,
		WriteTimeout:                  time.Duration(cfg.Bidder.BidTimeoutMs) * time.Millisecond,
		Concurrency:                   524288,
		NoDefaultServerHeader:         true,
		NoDefaultDate:                 true,
		DisableHeaderNamesNormalizing: true,
	}

	go func() {
		logger.Info("bidder listening", zap.String("addr", cfg.Bidder.ListenAddr))
		if err := server.ListenAndServe(cfg.Bidder.ListenAddr); err != nil {
			log.Fatalf("bidder server: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down bidder")
	server.Shutdown()
	budgetCtrl.Stop()
	freqCapper.Stop()
}

// Bidder processes bid requests.
type Bidder struct {
	cfg       *config.Config
	budget    *budget.Controller
	freq      *frequency.Capper
	dmp       *dmp.Client
	targeting *targeting.Engine
	auction   *auction.Engine
	logger    *zap.Logger
	pool      *ants.Pool
}

func (b *Bidder) handleRequest(ctx *fasthttp.RequestCtx) {
	switch {
	case string(ctx.Path()) == "/v1/bid" && string(ctx.Method()) == "POST":
		// Use worker pool to bound memory usage under extreme load.
		body := make([]byte, len(ctx.Request.Body()))
		copy(body, ctx.Request.Body())

		done := make(chan struct{}, 1)
		var respBody []byte
		var statusCode int

		err := b.pool.Submit(func() {
			defer close(done)
			respBody, statusCode = b.processBid(body)
		})
		if err != nil {
			// Pool is full — return no-bid rather than queuing indefinitely.
			ctx.SetStatusCode(fasthttp.StatusNoContent)
			metrics.ErrorsTotal.WithLabelValues("bidder", "pool_full").Inc()
			return
		}

		<-done
		ctx.SetStatusCode(statusCode)
		if len(respBody) > 0 {
			ctx.SetContentType("application/json")
			ctx.SetBody(respBody)
		}

	case string(ctx.Path()) == "/health":
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.SetBodyString(`{"status":"ok","campaigns":` +
			fmt.Sprintf("%d", b.targeting.CampaignCount()) + `}`)

	default:
		ctx.SetStatusCode(fasthttp.StatusNotFound)
	}
}

// processBid executes the full bidding pipeline for a request body.
// Returns the response body and HTTP status code.
func (b *Bidder) processBid(body []byte) ([]byte, int) {
	start := time.Now()

	req := openrtb.AcquireBidRequest()
	defer openrtb.ReleaseBidRequest(req)

	if err := json.Unmarshal(body, req); err != nil {
		metrics.ErrorsTotal.WithLabelValues("bidder", "parse_error").Inc()
		return nil, fasthttp.StatusBadRequest
	}

	if len(req.Imp) == 0 {
		return nil, fasthttp.StatusNoContent
	}

	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(b.cfg.Bidder.BidTimeoutMs)*time.Millisecond)
	defer cancel()

	// Step 1: Enrich request with DMP user profile data.
	b.dmp.EnrichRequest(ctx, req)

	imp := &req.Imp[0] // Process the first impression slot.

	// Step 2: Build targeting request from bid request signals.
	tReq := buildTargetingRequest(req, imp)

	// Step 3: Run targeting — find candidate ads.
	tResult := b.targeting.Match(tReq)
	if len(tResult.Candidates) == 0 {
		return nil, fasthttp.StatusNoContent
	}

	// Step 4: Filter by budget and frequency cap.
	eligible := b.filterCandidates(ctx, req, tResult.Candidates)
	if len(eligible) == 0 {
		return nil, fasthttp.StatusNoContent
	}

	// Step 5: Run auction.
	result := b.auction.RunAuction(imp, eligible)
	if result.Winner == nil {
		return nil, fasthttp.StatusNoContent
	}

	// Step 6: Build OpenRTB BidResponse.
	resp := auction.BuildBidResponse(req.ID, imp, result)
	defer openrtb.ReleaseBidResponse(resp)

	respBody, err := json.Marshal(resp)
	if err != nil {
		metrics.ErrorsTotal.WithLabelValues("bidder", "marshal_error").Inc()
		return nil, fasthttp.StatusInternalServerError
	}

	metrics.BidLatency.WithLabelValues("bidder_total").Observe(time.Since(start).Seconds())
	return respBody, fasthttp.StatusOK
}

// filterCandidates removes candidates that fail budget or frequency checks.
func (b *Bidder) filterCandidates(ctx context.Context, req *openrtb.BidRequest, candidates []*targeting.AdCampaign) []*targeting.AdCampaign {
	userID := ""
	if req.User != nil {
		userID = req.User.ID
	}
	if userID == "" && req.Device != nil {
		userID = req.Device.IFA
	}

	eligible := candidates[:0] // Reuse underlying array.
	impID := req.ID

	for _, c := range candidates {
		// Budget check (fast — atomic local token bucket).
		bidMicros := int64(c.BaseBidCPM * 1e6)
		if !b.budget.CanSpend(c.ID, bidMicros) {
			continue
		}

		// Frequency cap check (bloom filter then Redis).
		if userID != "" {
			cap := &frequency.CampaignFreqCap{
				CampaignID:     c.ID,
				MaxImpressions: c.FreqCapImpressions,
				Window:         time.Duration(c.FreqCapWindowHours) * time.Hour,
			}
			if !b.freq.IsAllowed(ctx, userID, c.ID, impID, cap) {
				continue
			}
		}

		eligible = append(eligible, c)
	}
	return eligible
}

// buildTargetingRequest converts an OpenRTB BidRequest to a TargetingRequest.
func buildTargetingRequest(req *openrtb.BidRequest, imp *openrtb.Impression) *targeting.TargetingRequest {
	t := &targeting.TargetingRequest{
		RequestID: req.ID,
		BidFloor:  imp.BidFloor,
	}

	if req.Device != nil {
		t.DeviceType = req.Device.DeviceType
		t.OS = req.Device.OS
		t.ConnectionType = req.Device.ConnectionType
		if req.Device.Geo != nil {
			t.Country = req.Device.Geo.Country
			t.Region = req.Device.Geo.Region
			t.City = req.Device.Geo.City
		}
	}

	if req.User != nil {
		t.UserID = req.User.ID
		// Collect segment IDs from enriched user data.
		for _, d := range req.User.Data {
			for _, seg := range d.Segment {
				t.Segments = append(t.Segments, seg.ID)
			}
		}
	}

	if req.Site != nil {
		t.IABCategories = req.Site.Cat
		t.Language = req.Site.Keywords // Simplified; production uses Accept-Language header
	} else if req.App != nil {
		t.IABCategories = req.App.Cat
	}

	if imp.Banner != nil {
		t.AdFormat = "banner"
		if imp.Banner.W != nil {
			t.ImpressionW = *imp.Banner.W
		}
		if imp.Banner.H != nil {
			t.ImpressionH = *imp.Banner.H
		}
	} else if imp.Video != nil {
		t.AdFormat = "video"
	} else if imp.Native != nil {
		t.AdFormat = "native"
	}

	return t
}
