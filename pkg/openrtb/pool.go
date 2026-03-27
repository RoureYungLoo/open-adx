package openrtb

import "sync"

// BidRequestPool reuses BidRequest objects to reduce GC pressure under high QPS.
// At 10M QPS, allocating new objects per request would create enormous GC overhead.
var BidRequestPool = sync.Pool{
	New: func() interface{} {
		return &BidRequest{
			Imp: make([]Impression, 0, 4),
		}
	},
}

// BidResponsePool reuses BidResponse objects.
var BidResponsePool = sync.Pool{
	New: func() interface{} {
		return &BidResponse{
			SeatBid: make([]SeatBid, 0, 1),
		}
	},
}

// AcquireBidRequest gets a BidRequest from the pool.
func AcquireBidRequest() *BidRequest {
	req := BidRequestPool.Get().(*BidRequest)
	req.reset()
	return req
}

// ReleaseBidRequest returns a BidRequest to the pool.
func ReleaseBidRequest(req *BidRequest) {
	BidRequestPool.Put(req)
}

// AcquireBidResponse gets a BidResponse from the pool.
func AcquireBidResponse() *BidResponse {
	resp := BidResponsePool.Get().(*BidResponse)
	resp.reset()
	return resp
}

// ReleaseBidResponse returns a BidResponse to the pool.
func ReleaseBidResponse(resp *BidResponse) {
	BidResponsePool.Put(resp)
}

func (r *BidRequest) reset() {
	r.ID = ""
	r.Imp = r.Imp[:0]
	r.Site = nil
	r.App = nil
	r.Device = nil
	r.User = nil
	r.AT = 0
	r.TMax = 0
	r.WSeat = r.WSeat[:0]
	r.BCat = r.BCat[:0]
	r.BAdv = r.BAdv[:0]
	r.Regs = nil
	r.Ext = nil
}

func (r *BidResponse) reset() {
	r.ID = ""
	r.SeatBid = r.SeatBid[:0]
	r.BidID = ""
	r.Cur = ""
	r.NoBidReason = 0
	r.Ext = nil
}
