// Package main implements the Ad Exchange API Gateway.
// This is the entry point for all bid requests from SSPs.
// Designed to handle 10M+ QPS with sub-millisecond per-hop overhead.
package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/open-adx/adx/cmd/gateway/server"
	"github.com/open-adx/adx/internal/config"
	"github.com/open-adx/adx/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttpadaptor"
)

func main() {
	cfg := config.Load()

	gw, err := server.NewGateway(cfg)
	if err != nil {
		log.Fatalf("failed to create gateway: %v", err)
	}

	// Expose Prometheus metrics on a separate port.
	go func() {
		metricsServer := &fasthttp.Server{
			Handler: fasthttpadaptor.NewFastHTTPHandler(promhttp.Handler()),
			Name:    "adx-metrics",
		}
		log.Printf("metrics listening on :9090")
		if err := metricsServer.ListenAndServe(":9090"); err != nil {
			log.Printf("metrics server error: %v", err)
		}
	}()

	// Warm up metrics registration.
	_ = metrics.BidRequestsTotal

	go func() {
		log.Printf("gateway listening on %s", cfg.Gateway.ListenAddr)
		if err := gw.ListenAndServe(); err != nil {
			log.Fatalf("gateway error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down gateway...")
	if err := gw.Shutdown(); err != nil {
		log.Printf("shutdown error: %v", err)
	}
}
