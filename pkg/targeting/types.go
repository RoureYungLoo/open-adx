// Package targeting implements the ad targeting engine.
// At the core is an inverted index: dimension:value → []AdID
// enabling sub-5ms candidate retrieval from millions of active ads.
package targeting

import "time"

// AdCampaign holds all information needed for targeting and bidding.
type AdCampaign struct {
	ID         string  `json:"id"`
	AdvertiserID string `json:"advertiser_id"`
	CreativeID string  `json:"creative_id"`

	// Targeting criteria — each field is a set of allowed values.
	// Empty slice means "any" (no restriction on that dimension).
	GeoCountries  []string `json:"geo_countries"`  // e.g., ["CHN", "USA"]
	GeoRegions    []string `json:"geo_regions"`    // ISO-3166-2 region codes
	GeoCities     []string `json:"geo_cities"`
	DeviceTypes   []int    `json:"device_types"`   // 1=desktop,2=phone,3=tablet
	OSTypes       []string `json:"os_types"`       // "iOS", "Android", "Windows"
	ConnectionTypes []int  `json:"connection_types"` // 2=WiFi,4=4G,5=5G
	Segments      []string `json:"segments"`       // Audience segment IDs
	IABCategories []string `json:"iab_categories"` // Site/app content categories
	Languages     []string `json:"languages"`

	// Bid and budget settings.
	BaseBidCPM      float64 `json:"base_bid_cpm"`   // Base bid price in USD CPM
	MaxBidCPM       float64 `json:"max_bid_cpm"`    // Maximum bid price
	DailyBudgetUSD  float64 `json:"daily_budget_usd"`
	TotalBudgetUSD  float64 `json:"total_budget_usd"`

	// Frequency capping.
	FreqCapImpressions int `json:"freq_cap_impressions"` // Max impressions per user
	FreqCapWindowHours int `json:"freq_cap_window_hours"` // Time window in hours

	// Ad creative.
	AdMarkup    string `json:"ad_markup"`
	AdDomain    string `json:"ad_domain"`
	Width       int    `json:"width"`
	Height      int    `json:"height"`
	CreativeType string `json:"creative_type"` // "banner", "video", "native"

	// Quality score affects eCPM ranking (0.0–1.0).
	QualityScore float64 `json:"quality_score"`

	// Predicted performance metrics (updated by ML pipeline).
	PredictedCTR float64 `json:"predicted_ctr"`
	PredictedCVR float64 `json:"predicted_cvr"`

	// Campaign lifecycle.
	Status    CampaignStatus `json:"status"`
	StartTime time.Time      `json:"start_time"`
	EndTime   time.Time      `json:"end_time"`
	UpdatedAt time.Time      `json:"updated_at"`
}

// CampaignStatus represents the lifecycle state of a campaign.
type CampaignStatus int

const (
	CampaignStatusDraft    CampaignStatus = 0
	CampaignStatusActive   CampaignStatus = 1
	CampaignStatusPaused   CampaignStatus = 2
	CampaignStatusArchived CampaignStatus = 3
	CampaignStatusDeleted  CampaignStatus = 4
)

// TargetingRequest encapsulates all request signals used for candidate matching.
type TargetingRequest struct {
	RequestID string

	// Geographic signals.
	Country string // ISO-3166-1-alpha-3
	Region  string // ISO-3166-2
	City    string

	// Device signals.
	DeviceType     int
	OS             string
	ConnectionType int

	// User identity and audience.
	UserID   string
	Segments []string // Audience segment IDs from DMP

	// Contextual signals.
	IABCategories []string // Site/app content categories
	Language      string

	// Impression constraints.
	BidFloor    float64
	ImpressionW int
	ImpressionH int
	AdFormat    string // "banner", "video", "native"
}

// TargetingResult contains the ads that matched targeting criteria.
type TargetingResult struct {
	Candidates []*AdCampaign
	MatchCount int // Total matches before TopK filtering
	DurationNs int64
}

// DimensionKey represents a targeting dimension key for the inverted index.
type DimensionKey string

// Predefined dimension key prefixes for the inverted index.
const (
	DimGeoCountry     DimensionKey = "geo:country:"
	DimGeoRegion      DimensionKey = "geo:region:"
	DimGeoCity        DimensionKey = "geo:city:"
	DimDeviceType     DimensionKey = "device:type:"
	DimOS             DimensionKey = "device:os:"
	DimConnectionType DimensionKey = "conn:type:"
	DimSegment        DimensionKey = "segment:"
	DimIABCategory    DimensionKey = "iab:"
	DimLanguage       DimensionKey = "lang:"
	DimAny            DimensionKey = "any" // Campaigns with no targeting restrictions
)
