package entitlement

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSnapshotOwnership(t *testing.T) {
	n := int32(10)
	p := Unknown("profile_reported")
	p.SubscribeLimit = &n
	p.Packages = []Package{{Key: "one"}}
	p.Markets = []Market{{Key: "US", Packages: []Package{{Key: "two"}}}}
	p.RateLimits = []Rate{{Command: 1, Limit: 2}}
	s := New(p, nil)
	n = 99
	p.Packages[0].Key = "bad"
	p.Markets[0].Packages[0].Key = "bad"
	p.RateLimits[0].Limit = 99
	v := s.Read()
	if *v.SubscribeLimit != 10 || v.Packages[0].Key != "one" || v.Markets[0].Packages[0].Key != "two" || v.RateLimits[0].Limit != 2 {
		t.Fatal("input alias retained")
	}
	*v.SubscribeLimit = 99
	v.Packages[0].Key = "bad"
	v.Markets[0].Packages[0].Key = "bad"
	v.RateLimits[0].Limit = 99
	v = s.Read()
	if *v.SubscribeLimit != 10 || v.Packages[0].Key != "one" || v.Markets[0].Packages[0].Key != "two" || v.RateLimits[0].Limit != 2 {
		t.Fatal("output alias retained")
	}
}

func TestRefreshConcurrentAdmission(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	s := New(Unknown("unknown"), func(ctx context.Context) (Snapshot, error) {
		close(entered)
		<-release
		p := Unknown("profile_reported")
		p.QuoteLevel = "fixture"
		return p, nil
	})
	now := time.Now()
	done := make(chan error, 1)
	go func() { _, e := s.Refresh(context.Background(), now); done <- e }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("fetch not entered")
	}
	if _, e := s.Refresh(context.Background(), now.Add(2*time.Minute)); !errors.Is(e, ErrRateLimited) {
		t.Fatal("parallel refresh admitted", e)
	}
	if s.Read().State != "unknown" {
		t.Fatal("cache modified before success")
	}
	close(release)
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("refresh did not exit")
	}
	if v := s.Read(); v.State != "profile_reported" || v.ProviderRequestPerformed {
		t.Fatal(v)
	}
}
