package main

import (
	"context"
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"time"
)

type demo struct {
	mu   sync.Mutex
	subs map[string]bool
	h    *hub.Hub
}

func (d *demo) Subscribe(_ context.Context, s string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.subs[s] = true
	return nil
}
func (d *demo) Unsubscribe(_ context.Context, s string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.subs, s)
	return nil
}
func (d *demo) Close() error { return nil }
func (d *demo) Quotes(_ context.Context, ss []string) ([]hub.Quote, error) {
	v := []hub.Quote{}
	for _, s := range ss {
		v = append(v, hub.Quote{Symbol: s, Last: "100.00", EventAt: time.Now().UnixMilli(), ReceivedAt: time.Now().UnixMilli(), Source: "synthetic-demo", Quality: "demo", Session: "unknown"})
	}
	return v, nil
}
func (d *demo) History(_ context.Context, q hub.Query) (hub.Series, error) {
	return hub.Series{}, hub.ErrUnsupported
}
func main() {
	token := os.Getenv("LB_HUB_TOKEN")
	if token == "" {
		log.Fatal("set LB_HUB_TOKEN")
	}
	d := &demo{subs: map[string]bool{}}
	h := hub.New(d, 480, 64)
	d.h = h
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		i := 0
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				i++
				d.mu.Lock()
				for s := range d.subs {
					h.Publish(hub.Quote{Symbol: s, Last: fmt.Sprintf("100.%02d", i%100), EventAt: now.UnixMilli(), Source: "synthetic-demo", Quality: "demo", Session: "unknown"})
				}
				d.mu.Unlock()
			}
		}
	}()
	srv := &http.Server{Addr: "127.0.0.1:44131", Handler: hub.Handler(h, token), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		_ = h.Close()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(c)
	}()
	log.Print("DEMO ONLY: http://127.0.0.1:44131")
	if e := srv.ListenAndServe(); e != http.ErrServerClosed {
		log.Fatal(e)
	}
}
