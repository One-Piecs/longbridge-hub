package historyapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/internal/authpolicy"
	"io"
	"mime"
	"net/http"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

const factorImportPath = "/v3/admin/factors/import"
const maxFactorImportBytes = 1 << 20

type FactorWriter interface {
	Register(context.Context, adjustment.FactorSet) (adjustment.Record, error)
}

func ValidFactorAdminToken(admin, reader string) bool {
	return authpolicy.ValidFactorAdminToken(admin, reader)
}

// Reject duplicate or case-variant JSON keys before decoding the typed
// FactorSet. Exact byte hashing is not enough to resolve ambiguous JSON.
func uniqueJSON(dec *json.Decoder, depth int) bool {
	if depth > 16 {
		return false
	}
	t, e := dec.Token()
	if e != nil {
		return false
	}
	switch t {
	case json.Delim('{'):
		seen := map[string]bool{}
		for dec.More() {
			k, e := dec.Token()
			key, ok := k.(string)
			if e != nil || !ok || seen[key] || len(key) > 128 {
				return false
			}
			for _, c := range key {
				if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
					return false
				}
			}
			seen[key] = true
			if !uniqueJSON(dec, depth+1) {
				return false
			}
		}
		t, e = dec.Token()
		return e == nil && t == json.Delim('}')
	case json.Delim('['):
		for dec.More() {
			if !uniqueJSON(dec, depth+1) {
				return false
			}
		}
		t, e = dec.Token()
		return e == nil && t == json.Delim(']')
	case json.Delim('}'), json.Delim(']'):
		return false
	default:
		return true
	}
}

func WithFactorImport(next http.Handler, c Config, source, admin string, writer FactorWriter) (http.Handler, error) {
	if next == nil || writer == nil || source == "" || len(source) > 64 || c.Source != "longbridge" || c.Basis != "date-v1" || c.Scope == "" || !ValidFactorAdminToken(admin, c.Token) {
		return nil, hub.ErrInvalid
	}
	lane := make(chan struct{}, 1)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != factorImportPath {
			next.ServeHTTP(w, r)
			return
		}
		auth := r.Header.Values("Authorization")
		if len(auth) != 1 || subtle.ConstantTimeCompare([]byte(auth[0]), []byte("Bearer "+admin)) != 1 {
			fail(w, 401, "unauthorized")
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			fail(w, 405, "method_not_allowed")
			return
		}
		permit, pins := r.Header.Values("X-Factor-Import-Permit"), r.Header.Values("X-Factor-Input-SHA256")
		mt, _, e := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if r.URL.RawQuery != "" || e != nil || mt != "application/json" || len(permit) != 1 || permit[0] != "1" || len(pins) != 1 || len(pins[0]) != 64 {
			fail(w, 400, "invalid_request")
			return
		}
		select {
		case lane <- struct{}{}:
			defer func() { <-lane }()
		default:
			fail(w, 429, "factor_import_busy")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		raw, e := io.ReadAll(http.MaxBytesReader(w, r.Body, maxFactorImportBytes))
		if e != nil {
			fail(w, 400, "invalid_factor_input")
			return
		}
		sum := sha256.Sum256(raw)
		if hex.EncodeToString(sum[:]) != pins[0] {
			fail(w, 400, "factor_digest_mismatch")
			return
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if !uniqueJSON(dec, 0) || dec.Decode(new(any)) != io.EOF {
			fail(w, 400, "invalid_factor_input")
			return
		}
		dec = json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		var f adjustment.FactorSet
		if e = dec.Decode(&f); e != nil || dec.Decode(new(any)) != io.EOF {
			fail(w, 400, "invalid_factor_input")
			return
		}
		symbol, e := hub.Normalize(f.Raw.Symbol)
		if e != nil || symbol != f.Raw.Symbol || f.Raw.Scope != c.Scope || f.Raw.Source != c.Source || f.Raw.Basis != c.Basis || f.Source != source {
			fail(w, 409, "factor_identity_mismatch")
			return
		}
		if _, e = adjustment.ProjectForward(f, f.Raw, f.Interval, nil, time.Now()); e != nil || ctx.Err() != nil {
			fail(w, 400, "invalid_factor_input")
			return
		}
		rec, e := writer.Register(ctx, f)
		switch {
		case errors.Is(e, adjustment.ErrFactorConflict), errors.Is(e, adjustment.ErrFactorClock):
			fail(w, 409, "factor_version_conflict")
			return
		case errors.Is(e, hub.ErrCapacity):
			fail(w, 429, "factor_registry_full")
			return
		case e != nil:
			fail(w, 503, "factor_registration_unavailable")
			return
		}
		body, e := json.Marshal(rec)
		if e != nil || len(body) > maxFactorImportBytes {
			fail(w, 503, "factor_receipt_unavailable")
			return
		}
		pin := sha256.Sum256(body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Factor-SHA256", hex.EncodeToString(pin[:]))
		w.WriteHeader(200)
		_, _ = w.Write(body)
	}), nil
}
