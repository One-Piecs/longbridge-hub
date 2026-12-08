package historyapi

import (
	"context"
	"encoding/json"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
)

type repairsFixture struct {
	readFunc
	read func(context.Context, storage.Dataset, int64, int) (storage.RepairPage, error)
}

func (f repairsFixture) RepairsForDataset(c context.Context, d storage.Dataset, a int64, n int) (storage.RepairPage, error) {
	return f.read(c, d, a, n)
}
func TestRepairDiagnosticsIdentityAndAuth(t *testing.T) {
	reads, fills := 0, 0
	leak := false
	r := repairsFixture{readFunc: func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("unexpected history read")
		return storage.CacheView{}, nil
	}, read: func(_ context.Context, d storage.Dataset, after int64, limit int) (storage.RepairPage, error) {
		reads++
		if d.Symbol != "AAPL.US" || d.Scope != cfg.Scope || d.Source != cfg.Source || d.Basis != cfg.Basis || d.Period != "1m" || d.Session != "regular" || d.Adjustment != "none" || after != 1 || limit != 1 {
			t.Fatal(d, after, limit)
		}
		if leak {
			d.Scope = "other"
		}
		next := int64(2)
		return storage.RepairPage{Tasks: []storage.RepairTask{{ID: 2, Dataset: d, Status: storage.RepairUnverified}}, NextAfter: &next}, nil
	}}
	h := handler(t, r, fillFunc(func(context.Context, storage.Dataset, storage.Interval) (historysync.Result, error) {
		fills++
		return historysync.Result{}, nil
	}))
	const path = "/v3/repairs?symbol=US:AAPL&after=1&limit=1"
	for _, tc := range []struct {
		path, token string
		status      int
	}{{path, "", 401}, {path + "&scope=other", cfg.Token, 400}, {path + "&symbol=700.HK", cfg.Token, 400}, {"/v3/repairs?symbol=AAPL.US&limit=1001", cfg.Token, 400}, {"/v3/repairs?symbol=AAPL.US&after=-1", cfg.Token, 400}, {path, cfg.Token, 200}} {
		w := call(h, "GET", tc.path, "", tc.token)
		if w.Code != tc.status {
			t.Fatal(w.Code, w.Body)
		}
		if w.Code == 200 {
			var v storage.RepairPage
			if json.Unmarshal(w.Body.Bytes(), &v) != nil || len(v.Tasks) != 1 || v.Tasks[0].Dataset.Scope != cfg.Scope || v.NextAfter == nil || *v.NextAfter != 2 {
				t.Fatal(w.Body)
			}
		}
	}
	leak = true
	if w := call(h, "GET", path, "", cfg.Token); w.Code != 503 {
		t.Fatal(w.Code, w.Body)
	}
	if w := call(h, "POST", path, "", cfg.Token); w.Code != 405 {
		t.Fatal(w.Code, w.Body)
	}
	if w := call(handler(t, r.readFunc, nil), "GET", path, "", cfg.Token); w.Code != 501 {
		t.Fatal(w.Code, w.Body)
	}
	if reads != 2 || fills != 0 {
		t.Fatal(reads, fills)
	}
}
