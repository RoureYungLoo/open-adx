// Package config provides centralized configuration management with hot-reload support.
package config

import (
	"sync/atomic"
	"unsafe"
)

// Config holds all service configuration.
type Config struct {
	Gateway  GatewayConfig  `yaml:"gateway"`
	Bidder   BidderConfig   `yaml:"bidder"`
	Redis    RedisConfig    `yaml:"redis"`
	Kafka    KafkaConfig    `yaml:"kafka"`
	Budget   BudgetConfig   `yaml:"budget"`
	FreqCap  FreqCapConfig  `yaml:"freq_cap"`
	DMP      DMPConfig      `yaml:"dmp"`
	Auction  AuctionConfig  `yaml:"auction"`
	Targeting TargetingConfig `yaml:"targeting"`
}

// GatewayConfig holds API Gateway settings.
type GatewayConfig struct {
	ListenAddr      string `yaml:"listen_addr"`
	ReadTimeout     int    `yaml:"read_timeout_ms"`
	WriteTimeout    int    `yaml:"write_timeout_ms"`
	MaxConnsPerIP   int    `yaml:"max_conns_per_ip"`
	GlobalRateLimit int    `yaml:"global_rate_limit_qps"`
	MaxRequestBody  int    `yaml:"max_request_body_bytes"`
}

// BidderConfig holds bidder node settings.
type BidderConfig struct {
	ListenAddr        string `yaml:"listen_addr"`
	WorkerPoolSize    int    `yaml:"worker_pool_size"`
	MaxCandidates     int    `yaml:"max_candidates"`
	BidTimeoutMs      int    `yaml:"bid_timeout_ms"`
	NumShards         int    `yaml:"num_shards"`
}

// RedisConfig holds Redis cluster settings.
type RedisConfig struct {
	Addrs          []string `yaml:"addrs"`
	Password       string   `yaml:"password"`
	PoolSize       int      `yaml:"pool_size"`
	MinIdleConns   int      `yaml:"min_idle_conns"`
	DialTimeoutMs  int      `yaml:"dial_timeout_ms"`
	ReadTimeoutMs  int      `yaml:"read_timeout_ms"`
	WriteTimeoutMs int      `yaml:"write_timeout_ms"`
}

// KafkaConfig holds Kafka settings.
type KafkaConfig struct {
	Brokers         []string `yaml:"brokers"`
	BidEventsTopic  string   `yaml:"bid_events_topic"`
	ImpressionTopic string   `yaml:"impression_topic"`
	ClickTopic      string   `yaml:"click_topic"`
	BatchSize       int      `yaml:"batch_size"`
	BatchTimeoutMs  int      `yaml:"batch_timeout_ms"`
}

// BudgetConfig holds budget control settings.
type BudgetConfig struct {
	SyncIntervalMs    int     `yaml:"sync_interval_ms"`
	LocalCapacityPct  float64 `yaml:"local_capacity_pct"` // Fraction of global budget assigned locally
	OverspendTolerance float64 `yaml:"overspend_tolerance"` // e.g., 0.01 = 1%
}

// FreqCapConfig holds frequency capping settings.
type FreqCapConfig struct {
	BloomFalsePositiveRate float64 `yaml:"bloom_false_positive_rate"`
	BloomExpectedItems     uint    `yaml:"bloom_expected_items"`
	DefaultWindowHours     int     `yaml:"default_window_hours"`
	DefaultMaxImpressions  int     `yaml:"default_max_impressions"`
}

// DMPConfig holds DMP/user profile service settings.
type DMPConfig struct {
	ServiceAddr    string `yaml:"service_addr"`
	TimeoutMs      int    `yaml:"timeout_ms"`
	LocalCacheSize int    `yaml:"local_cache_size"` // Number of user profiles cached in-process
	LocalCacheTTLs int    `yaml:"local_cache_ttl_seconds"`
}

// AuctionConfig holds auction engine settings.
type AuctionConfig struct {
	Type           int     `yaml:"type"` // 1=first price, 2=second price
	FloorPriceCPM  float64 `yaml:"floor_price_cpm"`
	ClearingMarkup float64 `yaml:"clearing_markup"` // Added to second price (e.g., 0.01 = $0.01 CPM)
}

// TargetingConfig holds targeting engine settings.
type TargetingConfig struct {
	IndexRebuildIntervalSec int `yaml:"index_rebuild_interval_sec"`
	MaxCandidatesPerDim     int `yaml:"max_candidates_per_dim"`
	TopKCandidates          int `yaml:"top_k_candidates"`
}

// atomicConfig holds a pointer to Config, enabling lock-free reads.
var atomicConfig unsafe.Pointer

// Load atomically loads the current config.
func Load() *Config {
	p := atomic.LoadPointer(&atomicConfig)
	if p == nil {
		return defaultConfig()
	}
	return (*Config)(p)
}

// Store atomically replaces the current config (used for hot-reload).
func Store(cfg *Config) {
	atomic.StorePointer(&atomicConfig, unsafe.Pointer(cfg))
}

func defaultConfig() *Config {
	return &Config{
		Gateway: GatewayConfig{
			ListenAddr:      ":8080",
			ReadTimeout:     100,
			WriteTimeout:    100,
			MaxConnsPerIP:   1000,
			GlobalRateLimit: 10_000_000,
			MaxRequestBody:  65536,
		},
		Bidder: BidderConfig{
			ListenAddr:     ":8081",
			WorkerPoolSize: 4096,
			MaxCandidates:  200,
			BidTimeoutMs:   50,
			NumShards:      256,
		},
		Budget: BudgetConfig{
			SyncIntervalMs:   100,
			LocalCapacityPct: 0.1,
			OverspendTolerance: 0.01,
		},
		FreqCap: FreqCapConfig{
			BloomFalsePositiveRate: 0.001,
			BloomExpectedItems:     10_000_000,
			DefaultWindowHours:     24,
			DefaultMaxImpressions:  3,
		},
		DMP: DMPConfig{
			TimeoutMs:      5,
			LocalCacheSize: 1_000_000,
			LocalCacheTTLs: 300,
		},
		Auction: AuctionConfig{
			Type:           2,
			FloorPriceCPM:  0.5,
			ClearingMarkup: 0.01,
		},
		Targeting: TargetingConfig{
			IndexRebuildIntervalSec: 30,
			MaxCandidatesPerDim:     10000,
			TopKCandidates:          50,
		},
	}
}
