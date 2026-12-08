package historyapi

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type priorityFixture struct {
	fillFunc
	priority historysync.Priority
	age      time.Duration
}

func (f *priorityFixture) FillWithPriority(_ context.Context, _ storage.Dataset, _ storage.Interval, age time.Duration, p historysync.Priority) (historysync.Result, error) {
	f.age = age
	f.priority = p
	return historysync.Result{}, nil
}
func TestPriorityAPI(t *testing.T) {
	r := readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("read")
		return storage.CacheView{}, nil
	})
	f := &priorityFixture{fillFunc: func(context.Context, storage.Dataset, storage.Interval) (historysync.Result, error) {
		t.Fatal("strict fill")
		return historysync.Result{}, nil
	}}
	h := handler(t, r, f)
	b := strings.TrimSuffix(body, "}") + `,"priority":"prefetch","max_age_seconds":600}`
	if w := call(h, "POST", "/v3/sync", b, cfg.Token); w.Code != 200 || f.priority != historysync.PriorityPrefetch || f.age != 10*time.Minute {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if w := call(h, "POST", "/v3/sync", strings.Replace(b, "prefetch", "urgent", 1), cfg.Token); w.Code != 400 {
		t.Fatal(w.Code)
	}
	if w := call(handler(t, r, f.fillFunc), "POST", "/v3/sync", b, cfg.Token); w.Code != 501 {
		t.Fatal(w.Code)
	}
}
