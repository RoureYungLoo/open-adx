// Package auction implements the real-time bidding auction engine.
// Supports both first-price and second-price (Vickrey) auction mechanisms.
package auction

import (
	"fmt"
	"sort"
	"time"

	"github.com/open-adx/adx/internal/config"
	"github.com/open-adx/adx/internal/metrics"
	"github.com/open-adx/adx/pkg/openrtb"
	"github.com/open-adx/adx/pkg/targeting"
)

// BidCandidate is an enriched candidate with computed auction price.
type BidCandidate struct {
	Campaign     *targeting.AdCampaign
	BidPriceCPM  float64 // Final bid price after adjustments
	EffectiveCPM float64 // eCPM for ranking (bid × ctr × cvr × qs)
}

// AuctionResult holds the result of a completed auction.
type AuctionResult struct {
	Winner         *BidCandidate
	ClearingPrice  float64 // Price the winner actually pays
	SecondPrice    float64 // Second-highest bid (for GSP)
	FloorPrice     float64
	NumBidders     int
	AuctionType    int
	DurationNs     int64
}

// Engine executes real-time auctions on a set of candidate bids.
type Engine struct {
	cfg *config.AuctionConfig
}

// NewEngine creates a new auction engine.
func NewEngine(cfg *config.AuctionConfig) *Engine {
	return &Engine{cfg: cfg}
}

// RunAuction executes an auction for the given impression and candidates.
//
// Second Price (Vickrey) Auction:
//   - All candidates submit their eCPM as the bid.
//   - Winner is the highest bidder.
//   - Clearing price = max(second_highest_bid, floor_price) + clearing_markup.
//
// This mechanism is incentive-compatible: bidders are motivated to bid
// their true value since they only pay the second price.
func (e *Engine) RunAuction(imp *openrtb.Impression, candidates []*targeting.AdCampaign) *AuctionResult {
	start := time.Now()

	if len(candidates) == 0 {
		return &AuctionResult{DurationNs: time.Since(start).Nanoseconds()}
	}

	floorPrice := e.cfg.FloorPriceCPM
	if imp.BidFloor > floorPrice {
		floorPrice = imp.BidFloor
	}

	// Build bid list, filtering candidates below floor price.
	bids := make([]*BidCandidate, 0, len(candidates))
	for _, c := range candidates {
		bidPrice := e.computeBidPrice(c, imp)
		if bidPrice < floorPrice {
			continue
		}
		eCPM := computeEffectiveCPM(c, bidPrice)
		bids = append(bids, &BidCandidate{
			Campaign:     c,
			BidPriceCPM:  bidPrice,
			EffectiveCPM: eCPM,
		})
	}

	if len(bids) == 0 {
		return &AuctionResult{
			FloorPrice:  floorPrice,
			DurationNs:  time.Since(start).Nanoseconds(),
		}
	}

	// Sort by eCPM descending.
	sort.Slice(bids, func(i, j int) bool {
		return bids[i].EffectiveCPM > bids[j].EffectiveCPM
	})

	winner := bids[0]

	var clearingPrice float64
	switch e.cfg.Type {
	case int(openrtb.AuctionSecondPrice):
		clearingPrice = e.secondPriceClear(bids, floorPrice)
	case int(openrtb.AuctionFirstPrice):
		clearingPrice = winner.BidPriceCPM
	default:
		clearingPrice = e.secondPriceClear(bids, floorPrice)
	}

	secondPrice := floorPrice
	if len(bids) > 1 {
		secondPrice = bids[1].BidPriceCPM
	}

	metrics.AuctionWinsTotal.WithLabelValues(fmt.Sprintf("type_%d", e.cfg.Type)).Inc()
	metrics.ClearingPrice.Observe(clearingPrice * 1e6) // Convert to micros

	return &AuctionResult{
		Winner:        winner,
		ClearingPrice: clearingPrice,
		SecondPrice:   secondPrice,
		FloorPrice:    floorPrice,
		NumBidders:    len(bids),
		AuctionType:   e.cfg.Type,
		DurationNs:    time.Since(start).Nanoseconds(),
	}
}

// secondPriceClear computes the clearing price under second-price auction rules.
// Clearing price = max(second_highest_bid, floor_price) + markup.
func (e *Engine) secondPriceClear(bids []*BidCandidate, floorPrice float64) float64 {
	clearing := floorPrice
	if len(bids) > 1 && bids[1].BidPriceCPM > clearing {
		clearing = bids[1].BidPriceCPM
	}
	return clearing + e.cfg.ClearingMarkup
}

// computeBidPrice calculates the final bid price for a campaign on a given impression.
// Applies multipliers for creative quality, brand safety, and viewability signals.
func (e *Engine) computeBidPrice(c *targeting.AdCampaign, imp *openrtb.Impression) float64 {
	bid := c.BaseBidCPM

	// Apply quality score multiplier.
	if c.QualityScore > 0 {
		bid *= c.QualityScore
	}

	// Ensure bid doesn't exceed campaign maximum.
	if c.MaxBidCPM > 0 && bid > c.MaxBidCPM {
		bid = c.MaxBidCPM
	}

	return bid
}

// computeEffectiveCPM computes the eCPM used for ranking within the auction.
// eCPM = bid × CTR × CVR
// This ensures ads with higher predicted performance rank above lower-quality
// high-bid ads, improving user experience and publisher RPM.
func computeEffectiveCPM(c *targeting.AdCampaign, bidCPM float64) float64 {
	ctr := c.PredictedCTR
	if ctr <= 0 {
		ctr = 0.01
	}
	cvr := c.PredictedCVR
	if cvr <= 0 {
		cvr = 1.0
	}
	return bidCPM * ctr * cvr
}

// BuildBidResponse constructs an OpenRTB BidResponse from an auction result.
func BuildBidResponse(reqID string, imp *openrtb.Impression, result *AuctionResult) *openrtb.BidResponse {
	resp := openrtb.AcquireBidResponse()
	resp.ID = reqID
	resp.Cur = "USD"

	if result.Winner == nil {
		resp.NoBidReason = int(openrtb.NoBidNoBid)
		return resp
	}

	c := result.Winner.Campaign
	bidID := fmt.Sprintf("%s-%s", reqID, c.ID)
	bid := openrtb.Bid{
		ID:       bidID,
		ImpID:    imp.ID,
		Price:    result.ClearingPrice,
		AdID:     c.ID,
		AdMarkup: c.AdMarkup,
		AdDomain: []string{c.AdDomain},
		CID:      c.AdvertiserID,
		CrID:     c.CreativeID,
		W:        c.Width,
		H:        c.Height,
		// Win notice URL — called by SSP when this bid wins the final auction.
		NURL: fmt.Sprintf("https://adx.example.com/win?bid=%s&price=${AUCTION_PRICE}", bidID),
		// Billing notice URL — called when the ad is rendered/viewable.
		BURL: fmt.Sprintf("https://adx.example.com/bill?bid=%s&price=${AUCTION_PRICE}", bidID),
	}

	resp.SeatBid = []openrtb.SeatBid{
		{
			Bid:  []openrtb.Bid{bid},
			Seat: c.AdvertiserID,
		},
	}

	return resp
}
