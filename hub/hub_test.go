package hub

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"
)

type fake struct {
	sub, unsub int
	fail       bool
}

func (f *fake) Quotes(context.Context, []string) ([]Quote, error) { return []Quote{}, nil }
func (f *fake) History(context.Context, Query) (Series, error)    { return Series{}, nil }
func (f *fake) Subscribe(context.Context, string) error {
	f.sub++
	if f.fail {
		return errors.New("ambiguous")
	}
	return nil
}
func (f *fake) Unsubscribe(context.Context, string) error { f.unsub++; return nil }
func (f *fake) Close() error                              { return nil }
func TestNormalize(t *testing.T) {
	for a, b := range map[string]string{"HKEX:00700": "700.HK", "US:aapl": "AAPL.US", "600519.SH": "600519.SH", "SZSE:000001": "000001.SZ"} {
		v, e := Normalize(a)
		if e != nil || v != b {
			t.Fatalf("%s: %s %v", a, v, e)
		}
	}
	for _, a := range []string{"700", "123.SH", "00000.HK", "AAPL.XX"} {
		if _, e := Normalize(a); e == nil {
			t.Fatal(a)
		}
	}
}
func TestSharedSubscription(t *testing.T) {
	f := &fake{}
	h := New(f, 1, 2)
	defer h.Close()
	ctx := context.Background()
	a, sa, e := h.Subscribe(ctx, "US:AAPL")
	if e != nil {
		t.Fatal(e)
	}
	b, sb, e := h.Subscribe(ctx, "AAPL.US")
	if e != nil {
		t.Fatal(e)
	}
	if _, _, e = h.Subscribe(ctx, "700.HK"); !errors.Is(e, ErrCapacity) {
		t.Fatal(e)
	}
	if f.sub != 1 {
		t.Fatal(f.sub)
	}
	h.Publish(Quote{Symbol: "AAPL.US", Last: "1.01", EventAt: 10})
	for _, ch := range []<-chan Event{a, b} {
		select {
		case v := <-ch:
			if v.Quote.Last != "1.01" {
				t.Fatal(v)
			}
		case <-time.After(time.Second):
			t.Fatal("no event")
		}
	}
	sa()
	sa()
	if f.unsub != 0 {
		t.Fatal(f.unsub)
	}
	sb()
	if f.unsub != 1 {
		t.Fatal(f.unsub)
	}
}
func TestOlderQuote(t *testing.T) {
	f := &fake{}
	h := New(f, 2, 3)
	defer h.Close()
	ch, stop, _ := h.Subscribe(context.Background(), "AAPL.US")
	defer stop()
	h.Publish(Quote{Symbol: "AAPL.US", Last: "2", EventAt: 20})
	h.Publish(Quote{Symbol: "AAPL.US", Last: "1", EventAt: 10})
	if (<-ch).Quote.Last != "2" || len(ch) != 0 {
		t.Fatal("older quote accepted")
	}
}
func TestAmbiguousSubscribe(t *testing.T) {
	f := &fake{fail: true}
	h := New(f, 2, 2)
	defer h.Close()
	if _, _, e := h.Subscribe(context.Background(), "AAPL.US"); e == nil {
		t.Fatal("wanted failure")
	}
	if h.Status()["status"] != "reconcile_required" {
		t.Fatal(h.Status())
	}
	if _, _, e := h.Subscribe(context.Background(), "700.HK"); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
}
func TestHTTP(t *testing.T) {
	h := New(&fake{}, 2, 2)
	defer h.Close()
	s := Handler(h, "test")
	for _, tc := range []struct {
		url, token string
		code       int
	}{{"/health", "", 200}, {"/v3/status", "", 401}, {"/v3/status", "test", 200}, {"/v3/quote?symbols=bad", "test", 400}, {"/v3/kline?symbol=AAPL.US&period=1d&count=1001&adjust=none&session=regular", "test", 400}, {"/v3/kline?symbol=AAPL.US&period=1d&count=10&adjust=none&session=regular", "test", 200}} {
		r := httptest.NewRequest("GET", tc.url, nil)
		if tc.token != "" {
			r.Header.Set("Authorization", "Bearer "+tc.token)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != tc.code {
			t.Fatalf("%s: %d", tc.url, w.Code)
		}
	}
}
