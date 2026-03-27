// Package openrtb implements OpenRTB 2.6 protocol types for real-time bidding.
package openrtb

// BidRequest is the top-level object sent by a Supply-Side Platform (SSP)
// to solicit bids from DSPs. Conforms to OpenRTB 2.6 §3.2.1.
type BidRequest struct {
	ID          string       `json:"id"`
	Imp         []Impression `json:"imp"`
	Site        *Site        `json:"site,omitempty"`
	App         *App         `json:"app,omitempty"`
	Device      *Device      `json:"device,omitempty"`
	User        *User        `json:"user,omitempty"`
	AT          int          `json:"at,omitempty"`   // Auction type: 1=first price, 2=second price
	TMax        int          `json:"tmax,omitempty"` // Maximum latency in ms
	WSeat       []string     `json:"wseat,omitempty"`
	AllImps     int          `json:"allimps,omitempty"`
	Cur         []string     `json:"cur,omitempty"`
	BCat        []string     `json:"bcat,omitempty"`  // Blocked advertiser categories
	BAdv        []string     `json:"badv,omitempty"`  // Blocked advertisers
	Regs        *Regs        `json:"regs,omitempty"`
	Ext         interface{}  `json:"ext,omitempty"`
}

// Impression represents an ad placement opportunity.
type Impression struct {
	ID                string   `json:"id"`
	Banner            *Banner  `json:"banner,omitempty"`
	Video             *Video   `json:"video,omitempty"`
	Native            *Native  `json:"native,omitempty"`
	DisplayManager    string   `json:"displaymanager,omitempty"`
	DisplayManagerVer string   `json:"displaymanagerver,omitempty"`
	Instl             int      `json:"instl,omitempty"` // 1=interstitial
	TagID             string   `json:"tagid,omitempty"`
	BidFloor          float64  `json:"bidfloor,omitempty"`
	BidFloorCur       string   `json:"bidfloorcur,omitempty"`
	Secure            *int     `json:"secure,omitempty"`
	IABCat            []string `json:"iabcat,omitempty"`
	Ext               interface{} `json:"ext,omitempty"`
}

// Banner describes a banner ad slot.
type Banner struct {
	W      *int     `json:"w,omitempty"`
	H      *int     `json:"h,omitempty"`
	Format []Format `json:"format,omitempty"`
	Pos    int      `json:"pos,omitempty"`
	MIMEs  []string `json:"mimes,omitempty"`
	Ext    interface{} `json:"ext,omitempty"`
}

// Format represents a size format for banner ads.
type Format struct {
	W int `json:"w"`
	H int `json:"h"`
}

// Video describes a video ad slot.
type Video struct {
	MIMEs          []string `json:"mimes"`
	MinDuration    int      `json:"minduration,omitempty"`
	MaxDuration    int      `json:"maxduration,omitempty"`
	Protocols      []int    `json:"protocols,omitempty"`
	W              int      `json:"w,omitempty"`
	H              int      `json:"h,omitempty"`
	StartDelay     *int     `json:"startdelay,omitempty"`
	Placement      int      `json:"placement,omitempty"`
	Linearity      int      `json:"linearity,omitempty"`
	Skip           int      `json:"skip,omitempty"`
	MinBitrate     int      `json:"minbitrate,omitempty"`
	MaxBitrate     int      `json:"maxbitrate,omitempty"`
	PlaybackMethod []int    `json:"playbackmethod,omitempty"`
	Ext            interface{} `json:"ext,omitempty"`
}

// Native describes a native ad placement.
type Native struct {
	Request string `json:"request"`
	Ver     string `json:"ver,omitempty"`
	Ext     interface{} `json:"ext,omitempty"`
}

// Site describes the publisher's website.
type Site struct {
	ID            string     `json:"id,omitempty"`
	Name          string     `json:"name,omitempty"`
	Domain        string     `json:"domain,omitempty"`
	Cat           []string   `json:"cat,omitempty"`
	SectionCat    []string   `json:"sectioncat,omitempty"`
	PageCat       []string   `json:"pagecat,omitempty"`
	Page          string     `json:"page,omitempty"`
	Ref           string     `json:"ref,omitempty"`
	Search        string     `json:"search,omitempty"`
	Mobile        int        `json:"mobile,omitempty"`
	PrivacyPolicy int        `json:"privacypolicy,omitempty"`
	Publisher     *Publisher `json:"publisher,omitempty"`
	Keywords      string     `json:"keywords,omitempty"`
	Ext           interface{} `json:"ext,omitempty"`
}

// App describes a mobile application.
type App struct {
	ID            string     `json:"id,omitempty"`
	Name          string     `json:"name,omitempty"`
	Bundle        string     `json:"bundle,omitempty"`
	Domain        string     `json:"domain,omitempty"`
	StoreURL      string     `json:"storeurl,omitempty"`
	Cat           []string   `json:"cat,omitempty"`
	Ver           string     `json:"ver,omitempty"`
	PrivacyPolicy int        `json:"privacypolicy,omitempty"`
	Paid          int        `json:"paid,omitempty"`
	Publisher     *Publisher `json:"publisher,omitempty"`
	Keywords      string     `json:"keywords,omitempty"`
	Ext           interface{} `json:"ext,omitempty"`
}

// Publisher describes the entity that controls the inventory.
type Publisher struct {
	ID     string   `json:"id,omitempty"`
	Name   string   `json:"name,omitempty"`
	Cat    []string `json:"cat,omitempty"`
	Domain string   `json:"domain,omitempty"`
	Ext    interface{} `json:"ext,omitempty"`
}

// Device describes the user's device.
type Device struct {
	UA             string `json:"ua,omitempty"`
	Geo            *Geo   `json:"geo,omitempty"`
	DNT            *int   `json:"dnt,omitempty"`
	Lmt            *int   `json:"lmt,omitempty"`
	IP             string `json:"ip,omitempty"`
	IPv6           string `json:"ipv6,omitempty"`
	DeviceType     int    `json:"devicetype,omitempty"` // 1=Computer,2=Phone,3=Tablet,4=CTV
	Make           string `json:"make,omitempty"`
	Model          string `json:"model,omitempty"`
	OS             string `json:"os,omitempty"`
	OSV            string `json:"osv,omitempty"`
	HWV            string `json:"hwv,omitempty"`
	H              int    `json:"h,omitempty"`
	W              int    `json:"w,omitempty"`
	PPI            int    `json:"ppi,omitempty"`
	ConnectionType int    `json:"connectiontype,omitempty"` // 0=Unknown,1=Ethernet,2=WiFi,4=4G,5=5G
	IFA            string `json:"ifa,omitempty"` // Advertising ID (IDFA/GAID)
	DIDSHA1        string `json:"didsha1,omitempty"`
	Ext            interface{} `json:"ext,omitempty"`
}

// Geo holds geographic information.
type Geo struct {
	Lat       float64 `json:"lat,omitempty"`
	Lon       float64 `json:"lon,omitempty"`
	Type      int     `json:"type,omitempty"` // 1=GPS,2=IP,3=User provided
	Accuracy  int     `json:"accuracy,omitempty"`
	Country   string  `json:"country,omitempty"` // ISO-3166-1-alpha-3 (e.g., "CHN")
	Region    string  `json:"region,omitempty"`  // ISO-3166-2 (e.g., "CN-BJ")
	Metro     string  `json:"metro,omitempty"`
	City      string  `json:"city,omitempty"`
	Zip       string  `json:"zip,omitempty"`
	UTCOffset int     `json:"utcoffset,omitempty"`
	Ext       interface{} `json:"ext,omitempty"`
}

// User describes the human user.
type User struct {
	ID       string   `json:"id,omitempty"`
	BuyerUID string   `json:"buyeruid,omitempty"`
	Yob      int      `json:"yob,omitempty"`
	Gender   string   `json:"gender,omitempty"` // "M", "F", "O"
	Keywords string   `json:"keywords,omitempty"`
	Data     []Data   `json:"data,omitempty"`
	Ext      interface{} `json:"ext,omitempty"`
}

// Data holds a collection of Segment objects from a data provider.
type Data struct {
	ID      string    `json:"id,omitempty"`
	Name    string    `json:"name,omitempty"`
	Segment []Segment `json:"segment,omitempty"`
}

// Segment represents an audience segment.
type Segment struct {
	ID    string `json:"id,omitempty"`
	Name  string `json:"name,omitempty"`
	Value string `json:"value,omitempty"`
}

// Regs captures any legal, governmental, or industry regulations in effect.
type Regs struct {
	Coppa int `json:"coppa,omitempty"` // 1=COPPA applies
	GDPR  *int `json:"gdpr,omitempty"` // 1=GDPR applies
	Ext   interface{} `json:"ext,omitempty"`
}

// BidResponse is the top-level object returned by a DSP.
type BidResponse struct {
	ID         string    `json:"id"`
	SeatBid    []SeatBid `json:"seatbid,omitempty"`
	BidID      string    `json:"bidid,omitempty"`
	Cur        string    `json:"cur,omitempty"`
	CustomData string    `json:"customdata,omitempty"`
	NoBidReason int      `json:"nbr,omitempty"`
	Ext        interface{} `json:"ext,omitempty"`
}

// SeatBid is a collection of bids from a single buyer seat.
type SeatBid struct {
	Bid   []Bid  `json:"bid"`
	Seat  string `json:"seat,omitempty"`
	Group int    `json:"group,omitempty"`
	Ext   interface{} `json:"ext,omitempty"`
}

// Bid represents a single bid for an impression.
type Bid struct {
	ID          string   `json:"id"`
	ImpID       string   `json:"impid"`
	Price       float64  `json:"price"`
	AdID        string   `json:"adid,omitempty"`
	NURL        string   `json:"nurl,omitempty"` // Win notice URL
	BURL        string   `json:"burl,omitempty"` // Billing notice URL
	LURL        string   `json:"lurl,omitempty"` // Loss notice URL
	AdMarkup    string   `json:"adm,omitempty"`
	AdDomain    []string `json:"adomain,omitempty"`
	Bundle      string   `json:"bundle,omitempty"`
	IURL        string   `json:"iurl,omitempty"`
	CID         string   `json:"cid,omitempty"`
	CrID        string   `json:"crid,omitempty"`
	Cat         []string `json:"cat,omitempty"`
	DealID      string   `json:"dealid,omitempty"`
	W           int      `json:"w,omitempty"`
	H           int      `json:"h,omitempty"`
	Exp         int      `json:"exp,omitempty"` // Advisory win notice timeout (seconds)
	Ext         interface{} `json:"ext,omitempty"`
}

// NoBidReasonCode represents standardized reasons for not bidding.
type NoBidReasonCode int

const (
	NoBidUnknown            NoBidReasonCode = 0
	NoBidTechnicalError     NoBidReasonCode = 1
	NoBidInvalidRequest     NoBidReasonCode = 2
	NoBidKnownWebSpider     NoBidReasonCode = 3
	NoBidSuspectedNonHuman  NoBidReasonCode = 4
	NoBidProxyIP            NoBidReasonCode = 5
	NoBidUnsupportedDevice  NoBidReasonCode = 6
	NoBidBlockedPublisher   NoBidReasonCode = 7
	NoBidBlockedContent     NoBidReasonCode = 8
	NoBidBlockedAd          NoBidReasonCode = 9
	NoBidOptedOutPrivacy    NoBidReasonCode = 10
	NoBidFrequencyCap       NoBidReasonCode = 11
	NoBidNoBid              NoBidReasonCode = 100
)

// AuctionType represents the auction mechanism.
type AuctionType int

const (
	AuctionFirstPrice  AuctionType = 1
	AuctionSecondPrice AuctionType = 2
)

// DeviceType constants.
const (
	DeviceTypeComputer  = 1
	DeviceTypePhone     = 2
	DeviceTypeTablet    = 3
	DeviceTypeCTV       = 4
	DeviceTypeSetTopBox = 6
)

// ConnectionType constants.
const (
	ConnTypeUnknown  = 0
	ConnTypeEthernet = 1
	ConnTypeWiFi     = 2
	ConnTypeCellular = 3
	ConnType4G       = 4
	ConnType5G       = 5
)
