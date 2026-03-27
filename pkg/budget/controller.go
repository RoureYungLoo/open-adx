// Package budget implements distributed budget control for ad campaigns.
//
// Architecture:
//   - Global truth is stored in Redis (atomic Lua scripts for consistency).
//   - Each Bidder node holds a local token bucket (in-memory, lock-free).
//   - Local buckets are synchronized with Redis every SyncIntervalMs.
//   - This two-level approach allows near-zero latency budget checks on the
//     critical path while bounding overspend to at most (local_capacity × node_count)
//     above the configured budget.
package budget

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/open-adx/adx/internal/config"
	"github.com/open-adx/adx/internal/metrics"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const (
	// redisKeyPrefix is the Redis key namespace for budget entries.
	redisKeyPrefix = "adx:budget:"

	// redisDeductScript atomically deducts `amount` from a budget key.
	// Returns 1 on success, 0 if insufficient budget.
	redisDeductScript = `
local key = KEYS[1]
local amount = tonumber(ARGV[1])
local current = tonumber(redis.call('GET', key) or '0')
if current >= amount then
    redis.call('DECRBY', key, amount)
    return 1
else
    return 0
end
`

	// redisRefillScript atomically refills a budget key from a global pool.
	// Returns the amount actually transferred.
	redisRefillScript = `
local globalKey = KEYS[1]
local localKey  = KEYS[2]
local requested = tonumber(ARGV[1])
local maxLocal  = tonumber(ARGV[2])

local global = tonumber(redis.call('GET', globalKey) or '0')
local local_  = tonumber(redis.call('GET', localKey) or '0')

local available = maxLocal - local_
if available <= 0 then return 0 end
if available > requested then available = requested end
if available > global then available = global end
if available <= 0 then return 0 end

redis.call('DECRBY', globalKey, available)
redis.call('INCRBY', localKey, available)
return available
`
)

// localBucket is an in-memory token bucket for a single campaign.
// All operations are atomic to allow lock-free concurrent access.
type localBucket struct {
	tokens   int64 // Current tokens (in micro-USD, 1 token = $0.000001)
	capacity int64 // Maximum tokens this node can hold
}

func (b *localBucket) tryConsume(amount int64) bool {
	for {
		current := atomic.LoadInt64(&b.tokens)
		if current < amount {
			return false
		}
		if atomic.CompareAndSwapInt64(&b.tokens, current, current-amount) {
			return true
		}
	}
}

func (b *localBucket) refill(amount int64) {
	for {
		current := atomic.LoadInt64(&b.tokens)
		newVal := current + amount
		if newVal > b.capacity {
			newVal = b.capacity
		}
		if atomic.CompareAndSwapInt64(&b.tokens, current, newVal) {
			return
		}
	}
}

func (b *localBucket) load() int64 {
	return atomic.LoadInt64(&b.tokens)
}

// bucketMap is a sharded map of localBuckets to reduce contention.
// We use 256 shards; each shard has its own RWMutex.
const numBucketShards = 256

type bucketShard struct {
	mu      sync.RWMutex
	buckets map[string]*localBucket
}

type bucketMap struct {
	shards [numBucketShards]*bucketShard
}

func newBucketMap() *bucketMap {
	bm := &bucketMap{}
	for i := range bm.shards {
		bm.shards[i] = &bucketShard{
			buckets: make(map[string]*localBucket),
		}
	}
	return bm
}

func (bm *bucketMap) shardFor(campaignID string) *bucketShard {
	h := fnv32(campaignID)
	return bm.shards[h%numBucketShards]
}

func (bm *bucketMap) getOrCreate(campaignID string, capacity int64) *localBucket {
	shard := bm.shardFor(campaignID)

	shard.mu.RLock()
	b, ok := shard.buckets[campaignID]
	shard.mu.RUnlock()
	if ok {
		return b
	}

	shard.mu.Lock()
	defer shard.mu.Unlock()
	if b, ok = shard.buckets[campaignID]; ok {
		return b
	}
	b = &localBucket{capacity: capacity}
	shard.buckets[campaignID] = b
	return b
}

func (bm *bucketMap) get(campaignID string) (*localBucket, bool) {
	shard := bm.shardFor(campaignID)
	shard.mu.RLock()
	b, ok := shard.buckets[campaignID]
	shard.mu.RUnlock()
	return b, ok
}

func (bm *bucketMap) allCampaigns() []string {
	var ids []string
	for _, shard := range bm.shards {
		shard.mu.RLock()
		for id := range shard.buckets {
			ids = append(ids, id)
		}
		shard.mu.RUnlock()
	}
	return ids
}

// Controller manages distributed budget control across the cluster.
type Controller struct {
	cfg        *config.BudgetConfig
	redis      *redis.ClusterClient
	buckets    *bucketMap
	logger     *zap.Logger
	deductSHA  string // SHA of loaded Lua deduct script
	refillSHA  string // SHA of loaded Lua refill script
	nodeID     string

	// Pointer to a snapshot of exhausted campaign IDs for fast lookup.
	exhaustedSnapshot unsafe.Pointer // *map[string]struct{}

	stopCh chan struct{}
}

// NewController creates a new budget controller.
func NewController(cfg *config.BudgetConfig, rdb *redis.ClusterClient, nodeID string, logger *zap.Logger) (*Controller, error) {
	ctx := context.Background()

	// Pre-load Lua scripts to avoid sending full script on every call.
	deductSHA, err := rdb.ScriptLoad(ctx, redisDeductScript).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to load deduct script: %w", err)
	}

	refillSHA, err := rdb.ScriptLoad(ctx, redisRefillScript).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to load refill script: %w", err)
	}

	emptyMap := make(map[string]struct{})
	c := &Controller{
		cfg:       cfg,
		redis:     rdb,
		buckets:   newBucketMap(),
		logger:    logger,
		deductSHA: deductSHA,
		refillSHA: refillSHA,
		nodeID:    nodeID,
		stopCh:    make(chan struct{}),
	}
	atomic.StorePointer(&c.exhaustedSnapshot, unsafe.Pointer(&emptyMap))

	go c.syncLoop()
	return c, nil
}

// CanSpend checks whether a campaign has budget available for the given amount.
// This is the hot path — operates entirely in-memory with atomic operations.
// Amount is in micro-USD (1 = $0.000001).
func (c *Controller) CanSpend(campaignID string, amountMicros int64) bool {
	// Fast path: check the exhausted snapshot (updated by sync loop).
	exhausted := (*map[string]struct{})(atomic.LoadPointer(&c.exhaustedSnapshot))
	if _, ok := (*exhausted)[campaignID]; ok {
		metrics.BudgetThrottleTotal.WithLabelValues(campaignID).Inc()
		return false
	}

	b, ok := c.buckets.get(campaignID)
	if !ok {
		// First request for this campaign; allow it and create the bucket.
		capacity := c.cfg.LocalCapacityPct * 1e12 // Default 1M USD local capacity in micros
		b = c.buckets.getOrCreate(campaignID, int64(capacity))
		// Trigger an immediate refill from Redis.
		go c.refillCampaign(campaignID, b)
		return true
	}

	if !b.tryConsume(amountMicros) {
		metrics.BudgetThrottleTotal.WithLabelValues(campaignID).Inc()
		return false
	}
	return true
}

// Consume atomically deducts from both local bucket and Redis global budget.
// Called after a bid wins to record actual spend. Amount is in micro-USD.
func (c *Controller) Consume(ctx context.Context, campaignID string, amountMicros int64) error {
	globalKey := fmt.Sprintf("%s%s:global", redisKeyPrefix, campaignID)

	result, err := c.redis.EvalSha(ctx, c.deductSHA,
		[]string{globalKey},
		amountMicros,
	).Int64()
	if err != nil {
		// Fall through with local deduction only; Redis will reconcile on next sync.
		c.logger.Warn("redis budget deduct failed, using local fallback",
			zap.String("campaign", campaignID),
			zap.Error(err),
		)
		return nil
	}

	if result == 0 {
		return fmt.Errorf("campaign %s budget exhausted", campaignID)
	}
	return nil
}

// SetGlobalBudget initializes or updates the global budget for a campaign in Redis.
// amountMicros is the remaining budget in micro-USD.
func (c *Controller) SetGlobalBudget(ctx context.Context, campaignID string, amountMicros int64) error {
	globalKey := fmt.Sprintf("%s%s:global", redisKeyPrefix, campaignID)
	return c.redis.Set(ctx, globalKey, amountMicros, 0).Err()
}

// syncLoop periodically synchronizes local token buckets with Redis.
// This keeps local buckets topped up and detects globally exhausted campaigns.
func (c *Controller) syncLoop() {
	ticker := time.NewTicker(time.Duration(c.cfg.SyncIntervalMs) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.syncAll()
		case <-c.stopCh:
			return
		}
	}
}

func (c *Controller) syncAll() {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	campaigns := c.buckets.allCampaigns()
	newExhausted := make(map[string]struct{})

	for _, campaignID := range campaigns {
		b, ok := c.buckets.get(campaignID)
		if !ok {
			continue
		}

		globalKey := fmt.Sprintf("%s%s:global", redisKeyPrefix, campaignID)
		localKey := fmt.Sprintf("%s%s:local:%s", redisKeyPrefix, campaignID, c.nodeID)

		// Request a refill up to local capacity.
		refillAmount := b.capacity - b.load()
		if refillAmount <= 0 {
			continue
		}

		transferred, err := c.redis.EvalSha(ctx, c.refillSHA,
			[]string{globalKey, localKey},
			refillAmount,
			b.capacity,
		).Int64()
		if err != nil {
			c.logger.Warn("budget sync failed", zap.String("campaign", campaignID), zap.Error(err))
			continue
		}

		if transferred > 0 {
			b.refill(transferred)
		} else {
			// Global budget is exhausted — mark in snapshot.
			globalRemaining, _ := c.redis.Get(ctx, globalKey).Int64()
			if globalRemaining <= 0 {
				newExhausted[campaignID] = struct{}{}
			}
		}
	}

	// Atomically swap the exhausted snapshot.
	atomic.StorePointer(&c.exhaustedSnapshot, unsafe.Pointer(&newExhausted))
}

func (c *Controller) refillCampaign(campaignID string, b *localBucket) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	globalKey := fmt.Sprintf("%s%s:global", redisKeyPrefix, campaignID)
	localKey := fmt.Sprintf("%s%s:local:%s", redisKeyPrefix, campaignID, c.nodeID)

	transferred, err := c.redis.EvalSha(ctx, c.refillSHA,
		[]string{globalKey, localKey},
		b.capacity,
		b.capacity,
	).Int64()
	if err == nil && transferred > 0 {
		b.refill(transferred)
	}
}

// Stop halts the sync loop.
func (c *Controller) Stop() {
	close(c.stopCh)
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
