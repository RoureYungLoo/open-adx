package auction

import (
	"testing"
	"time"

	"github.com/open-adx/adx/internal/config"
	"github.com/open-adx/adx/pkg/openrtb"
	"github.com/open-adx/adx/pkg/targeting"
)

func makeAuctionEngine(auctionType int) *Engine {
	return NewEngine(&config.AuctionConfig{
		Type:           auctionType,
		FloorPriceCPM:  0.5,
		ClearingMarkup: 0.01,
	})
}

func makeCampaign(id string, bidCPM float64) *targeting.AdCampaign {
	return &targeting.AdCampaign{
		ID:           id,
		BaseBidCPM:   bidCPM,
		MaxBidCPM:    bidCPM * 2,
		QualityScore: 1.0,
		PredictedCTR: 0.05,
		PredictedCVR: 1.0,
		AdMarkup:     "<div>ad</div>",
		AdDomain:     "example.com",
		Status:       targeting.CampaignStatusActive,
		StartTime:    time.Now().Add(-time.Hour),
		EndTime:      time.Now().Add(24 * time.Hour),
	}
}

func makeImpression(bidFloor float64) *openrtb.Impression {
	w, h := 300, 250
	return &openrtb.Impression{
		ID:          "imp-001",
		BidFloor:    bidFloor,
		BidFloorCur: "USD",
		Banner:      &openrtb.Banner{W: &w, H: &h},
	}
}

func TestSecondPriceAuction(t *testing.T) {
	engine := makeAuctionEngine(int(openrtb.AuctionSecondPrice))

	candidates := []*targeting.AdCampaign{
		makeCampaign("c1", 5.0), // Highest bid
		makeCampaign("c2", 3.0), // Second highest
		makeCampaign("c3", 2.0),
	}
	imp := makeImpression(0.5)

	result := engine.RunAuction(imp, candidates)

	if result.Winner == nil {
		t.Fatal("expected a winner")
	}
	if result.Winner.Campaign.ID != "c1" {
		t.Errorf("expected c1 to win, got %s", result.Winner.Campaign.ID)
	}

	// Clearing price should be second price (3.0) + markup (0.01) = 3.01
	expected := 3.0 + 0.01
	if result.ClearingPrice != expected {
		t.Errorf("expected clearing price %.2f, got %.2f", expected, result.ClearingPrice)
	}
}

func TestFirstPriceAuction(t *testing.T) {
	engine := makeAuctionEngine(int(openrtb.AuctionFirstPrice))

	candidates := []*targeting.AdCampaign{
		makeCampaign("c1", 5.0),
		makeCampaign("c2", 3.0),
	}
	imp := makeImpression(0.5)

	result := engine.RunAuction(imp, candidates)

	if result.Winner == nil {
		t.Fatal("expected a winner")
	}

	// First price: winner pays their own bid.
	if result.ClearingPrice != 5.0 {
		t.Errorf("expected first-price clearing at 5.0, got %.2f", result.ClearingPrice)
	}
}

func TestFloorPriceFiltering(t *testing.T) {
	engine := makeAuctionEngine(int(openrtb.AuctionSecondPrice))

	// All candidates bid below floor.
	candidates := []*targeting.AdCampaign{
		makeCampaign("c1", 0.3),
		makeCampaign("c2", 0.4),
	}
	imp := makeImpression(1.0) // Floor = $1.0 CPM

	result := engine.RunAuction(imp, candidates)

	if result.Winner != nil {
		t.Error("expected no winner when all bids are below floor")
	}
}

func TestSingleBidderAuction(t *testing.T) {
	engine := makeAuctionEngine(int(openrtb.AuctionSecondPrice))

	candidates := []*targeting.AdCampaign{
		makeCampaign("c1", 5.0),
	}
	imp := makeImpression(0.5)

	result := engine.RunAuction(imp, candidates)

	if result.Winner == nil {
		t.Fatal("expected winner with single bidder")
	}

	// With single bidder, clearing = floor + markup = 0.5 + 0.01
	expected := 0.5 + 0.01
	if result.ClearingPrice != expected {
		t.Errorf("expected clearing price %.2f, got %.2f", expected, result.ClearingPrice)
	}
}

func TestEmptyCandidates(t *testing.T) {
	engine := makeAuctionEngine(int(openrtb.AuctionSecondPrice))
	imp := makeImpression(0.5)

	result := engine.RunAuction(imp, nil)

	if result == nil {
		t.Fatal("expected non-nil result even with no candidates")
	}
	if result.Winner != nil {
		t.Error("expected no winner with empty candidates")
	}
}

func TestBuildBidResponse(t *testing.T) {
	engine := makeAuctionEngine(int(openrtb.AuctionSecondPrice))

	candidates := []*targeting.AdCampaign{
		makeCampaign("c1", 5.0),
		makeCampaign("c2", 3.0),
	}
	imp := makeImpression(0.5)

	result := engine.RunAuction(imp, candidates)
	resp := BuildBidResponse("req-001", imp, result)

	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if len(resp.SeatBid) == 0 {
		t.Fatal("expected at least one seat bid")
	}
	if len(resp.SeatBid[0].Bid) == 0 {
		t.Fatal("expected at least one bid")
	}

	bid := resp.SeatBid[0].Bid[0]
	if bid.ImpID != imp.ID {
		t.Errorf("expected imp ID %s, got %s", imp.ID, bid.ImpID)
	}
	if bid.Price <= 0 {
		t.Error("expected positive clearing price in bid response")
	}
}

func BenchmarkRunAuction(b *testing.B) {
	engine := makeAuctionEngine(int(openrtb.AuctionSecondPrice))

	candidates := make([]*targeting.AdCampaign, 50)
	for i := range candidates {
		candidates[i] = makeCampaign(
			"c"+string(rune('0'+i)),
			float64(i+1)*0.1+0.5,
		)
	}
	imp := makeImpression(0.5)

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		engine.RunAuction(imp, candidates)
	}
}
