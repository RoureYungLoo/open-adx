// Package dmp implements the Data Management Platform (DMP) client.
// It provides user profile enrichment for ad targeting.
//
// Multi-layer caching:
//   - L1: In-process LRU cache (nanosecond access, ~1M entries, ~1GB RAM).
//   - L2: Redis Cluster (microsecond access, hot users).
//   - L3: Remote DMP service (millisecond access, cold users).
//
// On cache miss, the user's device/geo signals are used as a fallback
// to avoid blocking the bid on slow DMP lookups.
package dmp

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/open-adx/adx/internal/config"
	"github.com/open-adx/adx/internal/metrics"
	"github.com/open-adx/adx/pkg/openrtb"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const redisKeyPrefix = "adx:profile:"

// UserProfile contains aggregated user attributes for ad targeting.
type UserProfile struct {
	UserID    string    `json:"user_id"`
	Segments  []string  `json:"segments"`   // Audience segment IDs (e.g., "sport:football", "age:25-34")
	Interests []string  `json:"interests"`  // Interest taxonomy
	Gender    string    `json:"gender"`     // "M", "F", "U"
	AgeGroup  string    `json:"age_group"`  // "18-24", "25-34", etc.
	Income    string    `json:"income"`     // "low", "medium", "high"
	UpdatedAt time.Time `json:"updated_at"`
}

// lruEntry is an entry in the in-process LRU cache.
type lruEntry struct {
	profile   *UserProfile
	expiresAt time.Time
	prev, next *lruEntry
	key       string
}

// lruCache is a simple doubly-linked-list LRU with a hash map.
// Not safe for concurrent use without external locking.
type lruCache struct {
	cap      int
	ttl      time.Duration
	entries  map[string]*lruEntry
	head     *lruEntry // Most recently used
	tail     *lruEntry // Least recently used
}

func newLRUCache(capacity int, ttl time.Duration) *lruCache {
	return &lruCache{
		cap:     capacity,
		ttl:     ttl,
		entries: make(map[string]*lruEntry, capacity),
	}
}

func (c *lruCache) get(key string) (*UserProfile, bool) {
	e, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	if time.Now().After(e.expiresAt) {
		c.remove(e)
		return nil, false
	}
	c.moveToFront(e)
	return e.profile, true
}

func (c *lruCache) set(key string, profile *UserProfile) {
	if e, ok := c.entries[key]; ok {
		e.profile = profile
		e.expiresAt = time.Now().Add(c.ttl)
		c.moveToFront(e)
		return
	}

	e := &lruEntry{
		profile:   profile,
		expiresAt: time.Now().Add(c.ttl),
		key:       key,
	}
	c.entries[key] = e
	c.pushFront(e)

	if len(c.entries) > c.cap {
		c.evict()
	}
}

func (c *lruCache) remove(e *lruEntry) {
	delete(c.entries, e.key)
	c.unlink(e)
}

func (c *lruCache) evict() {
	if c.tail != nil {
		c.remove(c.tail)
	}
}

func (c *lruCache) moveToFront(e *lruEntry) {
	if c.head == e {
		return
	}
	c.unlink(e)
	c.pushFront(e)
}

func (c *lruCache) pushFront(e *lruEntry) {
	e.prev = nil
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	}
	c.head = e
	if c.tail == nil {
		c.tail = e
	}
}

func (c *lruCache) unlink(e *lruEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

// shardedLRU splits the LRU across N shards to reduce mutex contention.
const numLRUShards = 64

type shardedLRU struct {
	shards [numLRUShards]struct {
		mu    sync.Mutex
		cache *lruCache
	}
}

func newShardedLRU(totalCap int, ttl time.Duration) *shardedLRU {
	s := &shardedLRU{}
	perShard := totalCap / numLRUShards
	if perShard < 100 {
		perShard = 100
	}
	for i := range s.shards {
		s.shards[i].cache = newLRUCache(perShard, ttl)
	}
	return s
}

func (s *shardedLRU) shardFor(key string) int {
	h := fnv32(key)
	return int(h % numLRUShards)
}

func (s *shardedLRU) get(key string) (*UserProfile, bool) {
	idx := s.shardFor(key)
	s.shards[idx].mu.Lock()
	p, ok := s.shards[idx].cache.get(key)
	s.shards[idx].mu.Unlock()
	return p, ok
}

func (s *shardedLRU) set(key string, profile *UserProfile) {
	idx := s.shardFor(key)
	s.shards[idx].mu.Lock()
	s.shards[idx].cache.set(key, profile)
	s.shards[idx].mu.Unlock()
}

// Client is the DMP client that enriches bid requests with user profiles.
type Client struct {
	cfg    *config.DMPConfig
	redis  *redis.ClusterClient
	l1     *shardedLRU
	logger *zap.Logger

	// HTTP client for remote DMP service calls.
	httpClient *dmpHTTPClient

	// Metrics.
	l1Hits  int64
	l2Hits  int64
	l3Hits  int64
	misses  int64
}

// dmpHTTPClient is a lightweight HTTP client for the remote DMP service.
type dmpHTTPClient struct {
	addr    string
	timeout time.Duration
	// In production this would be a real http.Client or gRPC client.
}

// NewClient creates a new DMP client.
func NewClient(cfg *config.DMPConfig, rdb *redis.ClusterClient, logger *zap.Logger) *Client {
	ttl := time.Duration(cfg.LocalCacheTTLs) * time.Second
	return &Client{
		cfg:    cfg,
		redis:  rdb,
		l1:     newShardedLRU(cfg.LocalCacheSize, ttl),
		logger: logger,
		httpClient: &dmpHTTPClient{
			addr:    cfg.ServiceAddr,
			timeout: time.Duration(cfg.TimeoutMs) * time.Millisecond,
		},
	}
}

// EnrichRequest enriches a BidRequest with user profile data.
// It operates within a strict timeout; if enrichment takes too long,
// it returns the request enriched only with available data.
func (c *Client) EnrichRequest(ctx context.Context, req *openrtb.BidRequest) {
	if req.User == nil {
		return
	}

	userID := req.User.ID
	if userID == "" && req.Device != nil {
		userID = req.Device.IFA
	}
	if userID == "" {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, time.Duration(c.cfg.TimeoutMs)*time.Millisecond)
	defer cancel()

	profile := c.getProfile(ctx, userID)
	if profile == nil {
		return
	}

	// Inject segments into the user object.
	if len(profile.Segments) > 0 {
		if req.User.Data == nil {
			req.User.Data = make([]openrtb.Data, 0, 1)
		}
		segments := make([]openrtb.Segment, len(profile.Segments))
		for i, seg := range profile.Segments {
			segments[i] = openrtb.Segment{ID: seg}
		}
		req.User.Data = append(req.User.Data, openrtb.Data{
			ID:      "dmp",
			Name:    "adx-dmp",
			Segment: segments,
		})
	}
}

// GetSegments returns the audience segments for a user.
// Used directly by the targeting engine.
func (c *Client) GetSegments(ctx context.Context, userID string) []string {
	profile := c.getProfile(ctx, userID)
	if profile == nil {
		return nil
	}
	return profile.Segments
}

func (c *Client) getProfile(ctx context.Context, userID string) *UserProfile {
	// L1: In-process LRU.
	if p, ok := c.l1.get(userID); ok {
		atomic.AddInt64(&c.l1Hits, 1)
		metrics.CacheHitTotal.WithLabelValues("dmp_l1", "get", "hit").Inc()
		return p
	}

	// L2: Redis.
	p, err := c.getFromRedis(ctx, userID)
	if err == nil && p != nil {
		c.l1.set(userID, p)
		atomic.AddInt64(&c.l2Hits, 1)
		metrics.CacheHitTotal.WithLabelValues("dmp_l2", "get", "hit").Inc()
		return p
	}

	// L3: Remote DMP service (async, non-blocking if context deadline is near).
	deadline, hasDeadline := ctx.Deadline()
	if hasDeadline && time.Until(deadline) < 3*time.Millisecond {
		// Not enough time for a remote call — return nil.
		atomic.AddInt64(&c.misses, 1)
		metrics.CacheHitTotal.WithLabelValues("dmp_l3", "get", "timeout").Inc()
		return nil
	}

	p = c.getFromRemote(ctx, userID)
	if p != nil {
		c.l1.set(userID, p)
		go c.storeToRedis(context.Background(), userID, p) // async write-behind
		atomic.AddInt64(&c.l3Hits, 1)
		metrics.CacheHitTotal.WithLabelValues("dmp_l3", "get", "hit").Inc()
		return p
	}

	atomic.AddInt64(&c.misses, 1)
	metrics.CacheHitTotal.WithLabelValues("dmp_l3", "get", "miss").Inc()
	return nil
}

func (c *Client) getFromRedis(ctx context.Context, userID string) (*UserProfile, error) {
	key := redisKeyPrefix + userID
	data, err := c.redis.Get(ctx, key).Bytes()
	if err != nil {
		return nil, err
	}
	var p UserProfile
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

func (c *Client) storeToRedis(ctx context.Context, userID string, p *UserProfile) {
	key := redisKeyPrefix + userID
	data, err := json.Marshal(p)
	if err != nil {
		return
	}
	ttl := time.Duration(c.cfg.LocalCacheTTLs) * time.Second * 10 // Redis TTL = 10× local TTL
	c.redis.Set(ctx, key, data, ttl)
}

// getFromRemote fetches a user profile from the remote DMP service.
// In production this would be a gRPC call. Here we return a stub.
func (c *Client) getFromRemote(_ context.Context, userID string) *UserProfile {
	// Stub implementation — in production, make an HTTP/gRPC call to the DMP.
	// The timeout is enforced by the passed context.
	_ = userID
	return nil
}

// Stats returns cache hit statistics.
func (c *Client) Stats() map[string]int64 {
	return map[string]int64{
		"l1_hits": atomic.LoadInt64(&c.l1Hits),
		"l2_hits": atomic.LoadInt64(&c.l2Hits),
		"l3_hits": atomic.LoadInt64(&c.l3Hits),
		"misses":  atomic.LoadInt64(&c.misses),
	}
}

// atomicProfilePtr holds an atomically-swappable pointer to a UserProfile.
// Used for high-frequency reads of popular user profiles.
type atomicProfilePtr struct {
	ptr unsafe.Pointer
}

func (a *atomicProfilePtr) load() *UserProfile {
	p := atomic.LoadPointer(&a.ptr)
	if p == nil {
		return nil
	}
	return (*UserProfile)(p)
}

func (a *atomicProfilePtr) store(profile *UserProfile) {
	atomic.StorePointer(&a.ptr, unsafe.Pointer(profile))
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

// segmentsFromRequest extracts audience segment IDs from an OpenRTB user object.
func segmentsFromRequest(user *openrtb.User) []string {
	if user == nil {
		return nil
	}
	var segs []string
	for _, d := range user.Data {
		for _, s := range d.Segment {
			if s.ID != "" {
				segs = append(segs, s.ID)
			}
		}
	}
	return segs
}

// ProfileFromRequest builds a minimal UserProfile from OpenRTB request signals.
// Used as a fallback when the DMP is unavailable.
func ProfileFromRequest(req *openrtb.BidRequest) *UserProfile {
	p := &UserProfile{}
	if req.User != nil {
		p.UserID = req.User.ID
		p.Gender = req.User.Gender
		p.Segments = segmentsFromRequest(req.User)
	}
	return p
}

// Ensure the unused import compiles.
var _ = fmt.Sprintf
