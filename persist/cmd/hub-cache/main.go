// hub-cache serves an existing local data directory without an upstream connection.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
)

func run() error {
	dir := flag.String("data", "", "existing local data directory (market.db)")
	source := flag.String("source", "longbridge", "dataset source")
	scope := flag.String("scope", "", "opaque dataset scope")
	basis := flag.String("basis", "", "dataset basis version")
	factorSource := flag.String("factor-source", "", "enable read-only registered factor access for this explicit source")
	flag.Parse()
	token := os.Getenv("LB_HUB_TOKEN")
	if *dir == "" || *scope == "" || *basis == "" || len(token) < 16 {
		return fmt.Errorf("require -data, -scope, -basis and LB_HUB_TOKEN (>=16 characters)")
	}
	lock, err := owner.Acquire(*dir)
	if err != nil {
		return err
	}
	defer lock.Release()
	path := filepath.Join(*dir, "market.db")
	if _, err = os.Stat(path); err != nil {
		return err
	} // do not silently create a new dataset
	s, err := persist.Open(path)
	if err != nil {
		return err
	}
	defer s.Close()
	var factors historyapi.FactorReader
	if *factorSource != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		registry, e := persist.OpenExistingFactorRegistryReadOnly(ctx, filepath.Join(*dir, "factors.db"))
		cancel()
		if e != nil {
			return e
		}
		defer registry.Close()
		factors = registry
	}
	h, err := historyapi.NewWithFactors(s, nil, historyapi.Config{Token: token, Source: *source, Scope: *scope, Basis: *basis}, nil, factors, *factorSource)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{Addr: "127.0.0.1:44131", Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 40 * time.Second, IdleTimeout: 60 * time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if srv.Shutdown(c) != nil {
			_ = srv.Close()
		}
	}()
	log.Print("offline cache listening on 127.0.0.1:44131")
	err = srv.ListenAndServe()
	stop()
	<-done
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}
func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
