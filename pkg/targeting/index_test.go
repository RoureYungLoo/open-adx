package targeting

import (
	"fmt"
	"testing"
	"time"
)

// makeCampaign builds a test AdCampaign with sensible defaults.
func makeCampaign(id string, countries []string, devices []int, segments []string) *AdCampaign {
	return &AdCampaign{
		ID:              id,
		AdvertiserID:    "adv-001",
		CreativeID:      "cr-001",
		GeoCountries:    countries,
		DeviceTypes:     devices,
		Segments:        segments,
		BaseBidCPM:      2.0,
		MaxBidCPM:       5.0,
		QualityScore:    0.8,
		PredictedCTR:    0.05,
		PredictedCVR:    1.0,
		Status:          CampaignStatusActive,
		StartTime:       time.Now().Add(-time.Hour),
		EndTime:         time.Now().Add(24 * time.Hour),
		FreqCapImpressions: 3,
		FreqCapWindowHours: 24,
	}
}

func TestEngineMatchBasic(t *testing.T) {
	engine := NewEngine(50)

	campaigns := []*AdCampaign{
		makeCampaign("c1", []string{"CHN"}, []int{2}, nil), // Mobile China
		makeCampaign("c2", []string{"USA"}, []int{1}, nil), // Desktop USA
		makeCampaign("c3", nil, nil, nil),                  // Global, any device
	}
	engine.RebuildIndex(campaigns)

	req := &TargetingRequest{
		RequestID:  "req-001",
		Country:    "CHN",
		DeviceType: 2, // mobile
		OS:         "Android",
	}

	result := engine.Match(req)
	if result == nil {
		t.Fatal("expected non-nil result")
	}

	// c1 (China+mobile) and c3 (any) should match; c2 (USA) should not.
	found := map[string]bool{}
	for _, c := range result.Candidates {
		found[c.ID] = true
	}

	if !found["c1"] {
		t.Error("expected c1 (CHN+mobile) to match")
	}
	if !found["c3"] {
		t.Error("expected c3 (any) to match")
	}
	if found["c2"] {
		t.Error("did not expect c2 (USA) to match CHN request")
	}
}

func TestEngineMatchSegments(t *testing.T) {
	engine := NewEngine(50)

	campaigns := []*AdCampaign{
		makeCampaign("seg1", nil, nil, []string{"sports", "tech"}),
		makeCampaign("seg2", nil, nil, []string{"beauty"}),
		makeCampaign("seg3", nil, nil, nil), // any segment
	}
	engine.RebuildIndex(campaigns)

	req := &TargetingRequest{
		RequestID:  "req-002",
		Country:    "CHN",
		DeviceType: 2,
		OS:         "iOS",
		Segments:   []string{"sports"},
	}

	result := engine.Match(req)
	found := map[string]bool{}
	for _, c := range result.Candidates {
		found[c.ID] = true
	}

	if !found["seg1"] {
		t.Error("expected seg1 (sports) to match")
	}
	if !found["seg3"] {
		t.Error("expected seg3 (any) to match")
	}
}

func TestEngineRebuildIsAtomic(t *testing.T) {
	engine := NewEngine(50)

	// Start with 10 campaigns.
	initial := make([]*AdCampaign, 10)
	for i := range initial {
		initial[i] = makeCampaign(fmt.Sprintf("c%d", i), nil, nil, nil)
	}
	engine.RebuildIndex(initial)

	if engine.CampaignCount() != 10 {
		t.Fatalf("expected 10 campaigns, got %d", engine.CampaignCount())
	}

	// Rebuild with 5 campaigns.
	engine.RebuildIndex(initial[:5])
	if engine.CampaignCount() != 5 {
		t.Fatalf("expected 5 campaigns after rebuild, got %d", engine.CampaignCount())
	}
}

func TestEngineTopK(t *testing.T) {
	engine := NewEngine(3) // Only top 3

	campaigns := make([]*AdCampaign, 10)
	for i := range campaigns {
		c := makeCampaign(fmt.Sprintf("c%d", i), nil, nil, nil)
		c.BaseBidCPM = float64(i + 1) // Increasing bid prices
		campaigns[i] = c
	}
	engine.RebuildIndex(campaigns)

	req := &TargetingRequest{
		RequestID:  "req-topk",
		Country:    "CHN",
		DeviceType: 2,
		OS:         "iOS",
	}
	result := engine.Match(req)

	if len(result.Candidates) != 3 {
		t.Fatalf("expected 3 candidates (TopK=3), got %d", len(result.Candidates))
	}

	// Top candidate should have highest eCPM.
	if result.Candidates[0].BaseBidCPM < result.Candidates[1].BaseBidCPM {
		t.Error("candidates should be sorted by eCPM descending")
	}
}

func TestEngineInactiveCampaignExcluded(t *testing.T) {
	engine := NewEngine(50)

	active := makeCampaign("active", nil, nil, nil)
	paused := makeCampaign("paused", nil, nil, nil)
	paused.Status = CampaignStatusPaused
	expired := makeCampaign("expired", nil, nil, nil)
	expired.EndTime = time.Now().Add(-time.Hour) // Already ended

	engine.RebuildIndex([]*AdCampaign{active, paused, expired})

	req := &TargetingRequest{
		RequestID:  "req-lifecycle",
		Country:    "CHN",
		DeviceType: 2,
		OS:         "iOS",
	}
	result := engine.Match(req)

	found := map[string]bool{}
	for _, c := range result.Candidates {
		found[c.ID] = true
	}

	if !found["active"] {
		t.Error("expected active campaign to match")
	}
	if found["paused"] {
		t.Error("paused campaign should not match")
	}
	if found["expired"] {
		t.Error("expired campaign should not match")
	}
}

func BenchmarkEngineMatch(b *testing.B) {
	engine := NewEngine(50)

	// Build a realistic index: 100K campaigns.
	campaigns := make([]*AdCampaign, 100_000)
	countries := []string{"CHN", "USA", "GBR", "DEU", "JPN", "KOR", "IND", "BRA"}
	devices := [][]int{{1}, {2}, {3}, nil}
	for i := range campaigns {
		c := makeCampaign(fmt.Sprintf("c%d", i), nil, nil, nil)
		c.GeoCountries = []string{countries[i%len(countries)]}
		c.DeviceTypes = devices[i%len(devices)]
		campaigns[i] = c
	}
	engine.RebuildIndex(campaigns)

	req := &TargetingRequest{
		RequestID:  "bench-req",
		Country:    "CHN",
		DeviceType: 2,
		OS:         "iOS",
		Segments:   []string{"sports", "tech"},
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			engine.Match(req)
		}
	})
}
