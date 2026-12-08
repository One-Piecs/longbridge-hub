package historyapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type policyFiller struct {
	fillFunc
	age time.Duration
}

func (f *policyFiller) FillWithMaxAge(_ context.Context, _ storage.Dataset, i storage.Interval, age time.Duration) (historysync.Result, error) {
	f.age = age
	return historysync.Result{Missing: []storage.Interval{i}, RefreshPending: []storage.Interval{}}, nil
}
func TestExplicitRecentPolicy(t *testing.T) {
	r := readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("read")
		return storage.CacheView{}, nil
	})
	f := &policyFiller{fillFunc: func(context.Context, storage.Dataset, storage.Interval) (historysync.Result, error) {
		t.Fatal("strict fill")
		return historysync.Result{}, nil
	}}
	h := handler(t, r, f)
	withAge := strings.TrimSuffix(body, "}") + `,"max_age_seconds":600}`
	w := call(h, "POST", "/v3/sync", withAge, cfg.Token)
	var v struct {
		Complete bool               `json:"coverage_complete"`
		Missing  []storage.Interval `json:"unverified_ranges"`
		Pending  []storage.Interval `json:"refresh_pending_ranges"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.Complete || len(v.Missing) != 1 || v.Pending == nil || len(v.Pending) != 0 || f.age != 10*time.Minute {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	for _, age := range []string{"-1", "86401", "1.5"} {
		w = call(h, "POST", "/v3/sync", strings.Replace(withAge, "600", age, 1), cfg.Token)
		if w.Code != 400 {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
	}
	h = handler(t, r, f.fillFunc)
	if w = call(h, "POST", "/v3/sync", withAge, cfg.Token); w.Code != 501 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}
