package realtime

import (
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const ProvisionalContract = "lbh.provisional.minute.v1"

type ProvisionalCandle struct {
	OpenAt        int64  `json:"open_at"`
	Open          string `json:"open"`
	High          string `json:"high"`
	Low           string `json:"low"`
	Close         string `json:"close"`
	Volume        string `json:"volume"`
	ReceivedAt    int64  `json:"received_at"`
	KnownAt       int64  `json:"known_at"`
	LocalRevision string `json:"local_revision"`
}
type ProvisionalEnvelope struct {
	Contract          string              `json:"contract"`
	StreamID          string              `json:"stream_id"`
	Epoch             string              `json:"epoch"`
	Reference         storage.Dataset     `json:"reference"`
	Dataset           storage.Dataset     `json:"dataset"`
	Status            string              `json:"status"`
	AsOf              int64               `json:"as_of"`
	Boundary          int64               `json:"boundary"`
	RetainedFrom      int64               `json:"retained_from"`
	CoverageCertified bool                `json:"coverage_certified"`
	ProviderVerified  bool                `json:"provider_verified"`
	Candles           []ProvisionalCandle `json:"candles"`
}

// A publisher is scoped to one owner-created stream identity. The caller
// must use a fresh unpredictable ID for every replacement/connection epoch.
// It is deliberately not mounted by live/main.go: candidate trades remain
// unverified. No request can create subscriptions or query the provider.
func NewProvisionalHandler(b *BatchHandoff, streamID, token string, clock func() time.Time) (http.Handler, error) {
	id, e := hex.DecodeString(streamID)
	if b == nil || e != nil || len(id) != 16 || hex.EncodeToString(id) != streamID || len(token) < 16 || clock == nil {
		return nil, hub.ErrInvalid
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.WriteHeader(401)
			return
		}
		if r.URL.Path != "/v3/provisional-minute" {
			w.WriteHeader(404)
			return
		}
		if r.Method != "GET" {
			w.Header().Set("Allow", "GET")
			w.WriteHeader(405)
			return
		}
		q, e := url.ParseQuery(r.URL.RawQuery)
		if e != nil || len(q) != 1 || len(q["symbol"]) != 1 || q.Get("symbol") != b.symbol {
			w.WriteHeader(400)
			return
		}
		out := provisionalEnvelope(b, streamID, clock())
		_ = json.NewEncoder(w).Encode(out)
	}), nil
}

func provisionalEnvelope(b *BatchHandoff, streamID string, now time.Time) ProvisionalEnvelope {
	v := b.Snapshot(now)
	h, s := v.Handoff, v.Handoff.Provisional
	out := ProvisionalEnvelope{Contract: ProvisionalContract, StreamID: streamID, Epoch: strconv.FormatUint(s.Epoch, 10), Reference: h.Reference, Dataset: s.Dataset, Status: "waiting", AsOf: s.AsOf, Boundary: h.Boundary, RetainedFrom: s.RetainedFrom, Candles: []ProvisionalCandle{}}
	if v.Revoked || s.RepairRequired {
		out.Status = "revoked"
	} else if h.SeedReady {
		out.Status = "active"
		for _, u := range s.Minutes {
			o := u.Observation
			out.Candles = append(out.Candles, ProvisionalCandle{OpenAt: o.Bar.OpenAt, Open: o.Bar.Open, High: o.Bar.High, Low: o.Bar.Low, Close: o.Bar.Close, Volume: strconv.FormatInt(o.Bar.Volume, 10), ReceivedAt: o.ReceivedAt, KnownAt: u.KnownAt, LocalRevision: strconv.FormatUint(u.LocalRevision, 10)})
		}
	}
	return out
}
