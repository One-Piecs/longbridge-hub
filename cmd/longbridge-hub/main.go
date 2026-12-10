package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub"
)

var (
	version   = "dev"
	commit    = "none"
	buildDate = "unknown"
)

func main() {
	// The capability frame must advertise the commit the binary was built from,
	// not a placeholder, so the ldflags-injected value is published before serve.
	hub.BuildCommit = commit
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "[longbridge-hub] Fatal error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cmd := "serve"
	rest := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		cmd = args[0]
		rest = args[1:]
	}

	switch cmd {
	case "version", "--version", "-v":
		fmt.Printf("longbridge-hub %s (commit=%s built=%s %s/%s %s)\n", version, commit, buildDate, runtime.GOOS, runtime.GOARCH, runtime.Version())
		return nil
	case "help", "-h", "--help":
		printUsage()
		return nil
	case "auth":
		return runAuthCmd(rest)
	case "serve":
		return runServeCmd(rest)
	default:
		// Allow flags directly on default serve invocation if flag name isn't matched above.
		printUsage()
		return fmt.Errorf("unknown subcommand %q", cmd)
	}
}

func printUsage() {
	fmt.Println(`Usage:
  longbridge-hub [serve] [--env-file <path>]
  longbridge-hub auth    [--env-file <path>]
  longbridge-hub version`)
}

func parseEnvFlag(name string, args []string) (string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	envFile := fs.String("env-file", "", "Optional path to hub.env file (does not override existing env vars)")
	if err := fs.Parse(args); err != nil {
		return "", err
	}
	return *envFile, nil
}

func loadRuntimeConfig(envFile string) (hub.HubConfig, error) {
	if envFile != "" {
		if err := hub.LoadEnvFile(envFile); err != nil {
			return hub.HubConfig{}, fmt.Errorf("load env file %q: %w", envFile, err)
		}
	}
	cfg, err := hub.LoadConfig(os.Getenv)
	if err != nil {
		return hub.HubConfig{}, err
	}
	if err := hub.ApplyUpstreamProxyProcessWide(cfg.UpstreamProxy); err != nil {
		return hub.HubConfig{}, err
	}
	return cfg, nil
}

func runAuthCmd(args []string) error {
	envFile, err := parseEnvFlag("auth", args)
	if err != nil {
		return err
	}
	cfg, err := loadRuntimeConfig(envFile)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.UpstreamProxy != "" {
		fmt.Printf("[longbridge-hub:auth] Using upstream proxy: %s\n", hub.RedactProxyURL(cfg.UpstreamProxy))
	}
	return hub.RunAuth(ctx, cfg, os.Stdout)
}

func runServeCmd(args []string) error {
	envFile, err := parseEnvFlag("serve", args)
	if err != nil {
		return err
	}
	cfg, err := loadRuntimeConfig(envFile)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	stopTrace,err:=hub.StartMarketTrace()
	if err!=nil{return err}
	defer stopTrace()
	upstream := hub.NewLongbridgeUpstream(cfg)
	meta := upstream.Init(ctx)

	gateway := hub.NewMarketGateway(hub.MarketGatewayOptions{
		Upstream: upstream,
		Config:   cfg,
	})
	server := hub.NewHubServer(gateway, cfg)
	addrs, err := server.Start()
	if err != nil {
		_ = upstream.Close()
		return err
	}

	listening := make([]string, 0, len(addrs))
	for _, a := range addrs {
		listening = append(listening, fmt.Sprintf("http://%s:%d", a.Host, a.Port))
	}
	if cfg.UpstreamProxy != "" {
		fmt.Printf("[longbridge-hub] Using upstream proxy: %s\n", hub.RedactProxyURL(cfg.UpstreamProxy))
	}
	fmt.Printf("[longbridge-hub] Listening on %s\n", strings.Join(listening, ", "))

	var retryWG sync.WaitGroup
	retryCancel := func() {}
	if meta.Ready {
		fmt.Printf("[longbridge-hub] %s\n", formatConnectedSummary(meta))
	} else if meta.Status == "auth_required" {
		fmt.Fprintf(os.Stderr, "[longbridge-hub] Started in degraded mode (%s): %s\n", meta.Status, meta.Reason)
	} else {
		fmt.Fprintf(os.Stderr, "[longbridge-hub] Started in degraded mode (%s): %s (will retry connecting in background)\n", meta.Status, meta.Reason)
		var retryCtx context.Context
		retryCtx, retryCancel = context.WithCancel(ctx)
		retryWG.Go(func() {
			hub.RetryStartupInit(retryCtx, 5*time.Second, 30*time.Second, upstream.Init, func(attempt int, m hub.UpstreamMeta, nextDelay time.Duration) {
				if m.Ready {
					fmt.Printf("[longbridge-hub] %s (recovered on retry #%d)\n", formatConnectedSummary(m), attempt)
					return
				}
				if m.Status == "auth_required" {
					fmt.Fprintf(os.Stderr, "[longbridge-hub] Startup reconnect stopped (%s): %s\n", m.Status, m.Reason)
					return
				}
				fmt.Fprintf(os.Stderr, "[longbridge-hub] Startup reconnect attempt #%d failed (%s): %s; retrying in %s\n", attempt, m.Status, m.Reason, nextDelay)
			})
		})
	}
	defer retryCancel()

	<-ctx.Done()
	fmt.Println("[longbridge-hub] Shutting down...")

	retryCancel()
	retryWG.Wait()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stopErr := server.Stop(shutdownCtx)
	closeErr := upstream.Close()
	if stopErr != nil {
		return stopErr
	}
	return closeErr
}

func formatConnectedSummary(meta hub.UpstreamMeta) string {
	var memberID int64
	if meta.MemberID != nil {
		memberID = *meta.MemberID
	}
	return fmt.Sprintf("Connected (%s) memberId=%d quoteLevel=%s packages=%d", meta.AuthMode, memberID, meta.QuoteLevel, len(meta.Packages))
}
