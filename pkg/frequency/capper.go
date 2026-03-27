// Package frequency implements per-user per-ad frequency capping.
//
// Two-tier design:
//   - Tier 1: Bloom filter in local memory for ultra-fast "definitely not seen" check.
//     False positive rate is configurable (default 0.1%). Zero false negatives.
//   - Tier 2: Redis ZSET sliding window for exact counting when the bloom filter
//     returns a possible hit.
//
// At 10M QPS with 95% new user-ad pairs, Tier 1 handles 9.5M req/s locally.
// Only 500K req/s go to Redis for exact counting.
package frequency

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bits-and-blooms/bloom/v3"
	"github.com/open-adx/adx/internal/config"
	"github.com/open-adx/adx/internal/metrics"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const (
	// redisKeyPrefix for frequency cap keys.
	redisKeyPrefix = "adx:freq:"

	// checkAndIncrScript atomically checks and increments a sliding window counter.
	// Returns 1 if under the cap (impression allowed), 0 if at/over cap.
	checkAndIncrScript = `
local key = KEYS[1]
local now = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local maxImpressions = tonumber(ARGV[3])
local impId = ARGV[4]

-- Remove expired entries outside the sliding window.
redis.call('ZREMRANGEBYSCORE', key, '-inf', now - windowMs)

-- Count current impressions in window.
local count = redis.call('ZCARD', key)

if tonumber(count) >= maxImpressions then
    return 0
end

-- Record this impression.
redis.call('ZADD', key, now, impId)
redis.call('PEXPIRE', key, windowMs * 2)  -- TTL = 2× window for safety

return 1
`
)

// CampaignFreqCap holds frequency cap parameters for a campaign.
type CampaignFreqCap struct {
	CampaignID     string
	MaxImpressions int           // Max impressions per user in the window
	Window         time.Duration // Time window duration
}

// bloomShard represents a shard of the global bloom filter.
// Sharding reduces contention and allows per-shard rotation.
type bloomShard struct {
	mu       sync.Mutex
	current  *bloom.BloomFilter
	previous *bloom.BloomFilter // Previous period, kept briefly for lookups
}

// Capper is the main frequency capping service.
type Capper struct {
	cfg        *config.FreqCapConfig
	redis      *redis.ClusterClient
	logger     *zap.Logger
	checkSHA   string // SHA of pre-loaded Lua script

	// Sharded bloom filters to reduce mutex contention.
	// 16 shards × ~60MB each = ~1GB total for 10M expected items.
	bloomShards [16]*bloomShard
	// Bloom filter hit counter (for telemetry).
	bloomHits int64
	bloomMiss int64

	stopCh chan struct{}
}

// NewCapper creates a new frequency capping service.
func NewCapper(cfg *config.FreqCapConfig, rdb *redis.ClusterClient, logger *zap.Logger) (*Capper, error) {
	ctx := context.Background()

	sha, err := rdb.ScriptLoad(ctx, checkAndIncrScript).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to load freq cap script: %w", err)
	}

	c := &Capper{
		cfg:      cfg,
		redis:    rdb,
		logger:   logger,
		checkSHA: sha,
		stopCh:   make(chan struct{}),
	}

	// Initialize bloom filter shards.
	itemsPerShard := cfg.BloomExpectedItems / 16
	if itemsPerShard < 1000 {
		itemsPerShard = 1000
	}
	for i := range c.bloomShards {
		c.bloomShards[i] = &bloomShard{
			current: bloom.NewWithEstimates(itemsPerShard, cfg.BloomFalsePositiveRate),
		}
	}

	// Rotate bloom filters hourly to prevent unbounded growth.
	go c.rotationLoop()
	return c, nil
}

// IsAllowed checks whether showing ad `adID` to user `userID` is allowed.
// Returns true if the impression is within the frequency cap.
//
// Algorithm:
//  1. Check bloom filter (local, lock-free). If "not present" → allow immediately.
//  2. If possibly present → check Redis exact counter.
//  3. If under cap → record impression and allow.
//  4. If at/over cap → block.
func (c *Capper) IsAllowed(ctx context.Context, userID, adID, impID string, cap *CampaignFreqCap) bool {
	bloomKey := bloomKey(userID, adID)
	shard := c.shardFor(bloomKey)

	shard.mu.Lock()
	inBloom := shard.current.TestString(bloomKey)
	if !inBloom && shard.previous != nil {
		inBloom = shard.previous.TestString(bloomKey)
	}
	shard.mu.Unlock()

	if !inBloom {
		// Definitely first time — add to bloom and allow.
		shard.mu.Lock()
		shard.current.AddString(bloomKey)
		shard.mu.Unlock()
		atomic.AddInt64(&c.bloomMiss, 1)
		metrics.CacheHitTotal.WithLabelValues("bloom", "check", "miss").Inc()
		return true
	}

	atomic.AddInt64(&c.bloomHits, 1)
	metrics.CacheHitTotal.WithLabelValues("bloom", "check", "hit").Inc()

	// Bloom filter indicates possible hit — do exact Redis check.
	return c.checkRedis(ctx, userID, adID, impID, cap)
}

// checkRedis performs an exact frequency check using a Redis sliding window.
func (c *Capper) checkRedis(ctx context.Context, userID, adID, impID string, cap *CampaignFreqCap) bool {
	maxImpressions := cap.MaxImpressions
	window := cap.Window
	if maxImpressions <= 0 {
		maxImpressions = c.cfg.DefaultMaxImpressions
	}
	if window <= 0 {
		window = time.Duration(c.cfg.DefaultWindowHours) * time.Hour
	}

	key := fmt.Sprintf("%s%s:%s", redisKeyPrefix, userID, adID)
	nowMs := time.Now().UnixMilli()
	windowMs := window.Milliseconds()

	result, err := c.redis.EvalSha(ctx, c.checkSHA,
		[]string{key},
		nowMs,
		windowMs,
		maxImpressions,
		impID,
	).Int64()

	if err != nil {
		// On Redis error, allow the impression (fail-open for revenue preservation).
		c.logger.Warn("freq cap redis check failed, failing open",
			zap.String("user", userID),
			zap.String("ad", adID),
			zap.Error(err),
		)
		return true
	}

	if result == 0 {
		metrics.FreqCapBlockedTotal.WithLabelValues(adID).Inc()
		return false
	}
	return true
}

// shardFor selects the bloom filter shard for a key.
func (c *Capper) shardFor(key string) *bloomShard {
	h := fnv32(key)
	return c.bloomShards[h%16]
}

// bloomKey constructs the key used in the bloom filter.
func bloomKey(userID, adID string) string {
	return userID + ":" + adID
}

// rotationLoop periodically rotates bloom filter shards to prevent unbounded growth.
// The previous shard is kept briefly for continuity of checks.
func (c *Capper) rotationLoop() {
	// Rotate every hour.
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			itemsPerShard := c.cfg.BloomExpectedItems / 16
			if itemsPerShard < 1000 {
				itemsPerShard = 1000
			}
			for _, shard := range c.bloomShards {
				shard.mu.Lock()
				shard.previous = shard.current
				shard.current = bloom.NewWithEstimates(itemsPerShard, c.cfg.BloomFalsePositiveRate)
				shard.mu.Unlock()
			}
			c.logger.Info("bloom filters rotated")
		case <-c.stopCh:
			return
		}
	}
}

// Stop halts background goroutines.
func (c *Capper) Stop() {
	close(c.stopCh)
}

// Stats returns current bloom filter hit/miss statistics.
func (c *Capper) Stats() (hits, misses int64) {
	return atomic.LoadInt64(&c.bloomHits), atomic.LoadInt64(&c.bloomMiss)
}

// fnv32 is a fast non-cryptographic hash for sharding.
func fnv32(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}
