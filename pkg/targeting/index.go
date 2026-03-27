package targeting

import (
	"fmt"
	"sort"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/open-adx/adx/internal/metrics"
)

// invertedIndex is the core data structure for ad targeting.
// It maps dimension:value → sorted []AdID.
//
// The index is rebuilt periodically (copy-on-write) to incorporate
// new/updated campaigns without blocking reads. The active index
// is swapped atomically, giving zero read-lock overhead.
type invertedIndex struct {
	// entries maps a targeting key to sorted campaign IDs.
	entries map[string][]string
	// campaigns maps campaign ID to the full AdCampaign object.
	campaigns map[string]*AdCampaign
}

// Engine is the main targeting engine.
// It holds an atomically-swappable pointer to an invertedIndex,
// so reads (the hot path) are completely lock-free.
type Engine struct {
	// Pointer to the current active index. Updated atomically.
	activeIndex unsafe.Pointer // *invertedIndex

	topK int
}

// NewEngine creates a new targeting engine.
func NewEngine(topK int) *Engine {
	if topK <= 0 {
		topK = 50
	}
	idx := &invertedIndex{
		entries:   make(map[string][]string),
		campaigns: make(map[string]*AdCampaign),
	}
	e := &Engine{topK: topK}
	atomic.StorePointer(&e.activeIndex, unsafe.Pointer(idx))
	return e
}

// RebuildIndex replaces the active index with one built from the given campaigns.
// This is safe to call concurrently with Match(); it uses atomic pointer swap
// so readers always see a complete, consistent snapshot.
func (e *Engine) RebuildIndex(campaigns []*AdCampaign) {
	start := time.Now()

	newIdx := &invertedIndex{
		entries:   make(map[string][]string, len(campaigns)*10),
		campaigns: make(map[string]*AdCampaign, len(campaigns)),
	}

	now := time.Now()
	for _, c := range campaigns {
		if c.Status != CampaignStatusActive {
			continue
		}
		if now.Before(c.StartTime) || now.After(c.EndTime) {
			continue
		}

		newIdx.campaigns[c.ID] = c
		e.indexCampaign(newIdx, c)
	}

	// Sort each posting list by quality score descending for early termination.
	for key := range newIdx.entries {
		ids := newIdx.entries[key]
		sort.Slice(ids, func(i, j int) bool {
			a := newIdx.campaigns[ids[i]]
			b := newIdx.campaigns[ids[j]]
			if a == nil || b == nil {
				return false
			}
			return effectiveCPM(a) > effectiveCPM(b)
		})
	}

	// Atomic swap — no lock needed, readers see the new index immediately.
	atomic.StorePointer(&e.activeIndex, unsafe.Pointer(newIdx))

	metrics.BidLatency.WithLabelValues("index_rebuild").Observe(time.Since(start).Seconds())
}

// indexCampaign adds a campaign's entries into the provided index.
func (e *Engine) indexCampaign(idx *invertedIndex, c *AdCampaign) {
	// Campaigns with no restrictions on a dimension are indexed under "any"
	// so they are always included in candidate sets.

	addToIndex := func(key string) {
		idx.entries[key] = append(idx.entries[key], c.ID)
	}

	if len(c.GeoCountries) == 0 {
		addToIndex(string(DimAny) + ":country")
	} else {
		for _, country := range c.GeoCountries {
			addToIndex(fmt.Sprintf("%s%s", DimGeoCountry, country))
		}
	}

	if len(c.GeoRegions) == 0 {
		addToIndex(string(DimAny) + ":region")
	} else {
		for _, region := range c.GeoRegions {
			addToIndex(fmt.Sprintf("%s%s", DimGeoRegion, region))
		}
	}

	if len(c.DeviceTypes) == 0 {
		addToIndex(string(DimAny) + ":device")
	} else {
		for _, dt := range c.DeviceTypes {
			addToIndex(fmt.Sprintf("%s%d", DimDeviceType, dt))
		}
	}

	if len(c.OSTypes) == 0 {
		addToIndex(string(DimAny) + ":os")
	} else {
		for _, os := range c.OSTypes {
			addToIndex(fmt.Sprintf("%s%s", DimOS, os))
		}
	}

	if len(c.Segments) == 0 {
		addToIndex(string(DimAny) + ":segment")
	} else {
		for _, seg := range c.Segments {
			addToIndex(fmt.Sprintf("%s%s", DimSegment, seg))
		}
	}

	if len(c.IABCategories) == 0 {
		addToIndex(string(DimAny) + ":iab")
	} else {
		for _, cat := range c.IABCategories {
			addToIndex(fmt.Sprintf("%s%s", DimIABCategory, cat))
		}
	}
}

// Match finds the top-K candidate ads for a given targeting request.
// This is the hot path — it must be lock-free and allocate minimally.
//
// Algorithm:
//  1. Load current index snapshot (atomic, lock-free).
//  2. Build a set of targeting keys from the request.
//  3. For each key, retrieve the posting list.
//  4. Intersect posting lists: a campaign must appear in ALL dimension lists.
//  5. Return top-K by eCPM.
func (e *Engine) Match(req *TargetingRequest) *TargetingResult {
	start := time.Now()

	idx := (*invertedIndex)(atomic.LoadPointer(&e.activeIndex))
	if idx == nil {
		return &TargetingResult{}
	}

	// Build candidate set by unioning all relevant posting lists.
	// We count occurrences per campaign ID; campaigns must match all
	// "mandatory" dimensions (geo, device, os) to be included.
	//
	// For segments and IAB categories, matching ANY segment is sufficient (OR logic).
	// For geo, device, os — if campaign restricts these, it must match (AND logic).

	type score struct {
		mandatoryHits int
		campaign      *AdCampaign
	}

	// Pre-allocate candidate map with estimated capacity.
	candidates := make(map[string]*score, 256)

	mandatoryDimCount := 3 // geo, device, os

	// Helper: add campaigns from a posting list to candidates.
	addFromList := func(key string, isMandatory bool) {
		list, ok := idx.entries[key]
		if !ok {
			return
		}
		for _, id := range list {
			c, exists := idx.campaigns[id]
			if !exists {
				continue
			}
			s, found := candidates[id]
			if !found {
				s = &score{campaign: c}
				candidates[id] = s
			}
			if isMandatory {
				s.mandatoryHits++
			}
		}
	}

	// Always include campaigns that target "any" for each mandatory dimension.
	addFromList(string(DimAny)+":country", true)
	addFromList(string(DimAny)+":device", true)
	addFromList(string(DimAny)+":os", true)

	// Specific geo matching.
	if req.Country != "" {
		addFromList(fmt.Sprintf("%s%s", DimGeoCountry, req.Country), true)
	}
	if req.Region != "" {
		addFromList(fmt.Sprintf("%s%s", DimGeoRegion, req.Region), false)
	}
	if req.City != "" {
		addFromList(fmt.Sprintf("%s%s", DimGeoCity, req.City), false)
	}

	// Device matching.
	if req.DeviceType > 0 {
		addFromList(fmt.Sprintf("%s%d", DimDeviceType, req.DeviceType), true)
	}
	if req.OS != "" {
		addFromList(fmt.Sprintf("%s%s", DimOS, req.OS), true)
	}
	if req.ConnectionType > 0 {
		addFromList(fmt.Sprintf("%s%d", DimConnectionType, req.ConnectionType), false)
	}

	// Audience segment matching (OR logic — matching any segment is sufficient).
	addFromList(string(DimAny)+":segment", false)
	for _, seg := range req.Segments {
		addFromList(fmt.Sprintf("%s%s", DimSegment, seg), false)
	}

	// IAB category matching.
	addFromList(string(DimAny)+":iab", false)
	for _, cat := range req.IABCategories {
		addFromList(fmt.Sprintf("%s%s", DimIABCategory, cat), false)
	}

	// Filter to campaigns that matched ALL mandatory dimensions.
	// Also filter by bid floor and creative format.
	eligible := make([]*AdCampaign, 0, len(candidates))
	for _, s := range candidates {
		if s.mandatoryHits < mandatoryDimCount {
			// Did not pass all mandatory AND conditions.
			// A campaign with "any" for a dimension counted toward mandatoryHits,
			// so campaigns that are too restrictive for the request are excluded.
			continue
		}
		c := s.campaign
		if c.BaseBidCPM < req.BidFloor {
			continue
		}
		eligible = append(eligible, c)
	}

	total := len(eligible)

	// Sort by eCPM descending and take top-K.
	sort.Slice(eligible, func(i, j int) bool {
		return effectiveCPM(eligible[i]) > effectiveCPM(eligible[j])
	})

	topK := e.topK
	if len(eligible) < topK {
		topK = len(eligible)
	}
	eligible = eligible[:topK]

	metrics.TargetingCandidates.Observe(float64(topK))

	return &TargetingResult{
		Candidates: eligible,
		MatchCount: total,
		DurationNs: time.Since(start).Nanoseconds(),
	}
}

// effectiveCPM computes the eCPM for ranking purposes.
// eCPM = bid × predicted_ctr × predicted_cvr × quality_score
func effectiveCPM(c *AdCampaign) float64 {
	ctr := c.PredictedCTR
	if ctr <= 0 {
		ctr = 0.01 // default 1% CTR if no prediction available
	}
	cvr := c.PredictedCVR
	if cvr <= 0 {
		cvr = 1.0
	}
	qs := c.QualityScore
	if qs <= 0 {
		qs = 0.5
	}
	return c.BaseBidCPM * ctr * cvr * qs
}

// CampaignCount returns the number of active campaigns in the current index.
func (e *Engine) CampaignCount() int {
	idx := (*invertedIndex)(atomic.LoadPointer(&e.activeIndex))
	if idx == nil {
		return 0
	}
	return len(idx.campaigns)
}
