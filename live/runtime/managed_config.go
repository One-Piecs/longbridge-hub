package runtime

import (
	"context"
	"fmt"
	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
)

// Transitional adapters: semantic validation remains in runtime until its
// typed service configuration is extracted.
func readManagedValues(r io.Reader) (map[string]string, error) { return hubconfig.ReadManagedValues(r) }
func loadManagedValues(path string) (map[string]string, error) {
	return hubconfig.LoadManagedValues(path)
}
func loadManagedConfig(path string) (map[string]string, error) {
	v, e := hubconfig.LoadInstalledValues(path)
	if e != nil {
		return nil, e
	}
	return validateManagedValues(v)
}
func validateManagedValues(values map[string]string) (map[string]string, error) {
	if !filepath.IsAbs(values["LB_HUB_DATA"]) {
		return nil, fmt.Errorf("managed data path must be absolute")
	}
	if len(values["LB_HUB_TOKEN"]) < 16 {
		return nil, fmt.Errorf("require managed token of at least 16 characters")
	}
	if id := values["LB_CLIENT_ID"]; id != "" && !validOAuthClientID(id) {
		return nil, fmt.Errorf("invalid managed client ID")
	}
	if _, err := readUpstreamProxy(func(k string) string { return values[k] }); err != nil {
		return nil, err
	}
	if _, err := readLAN(func(k string) string { return values[k] }); err != nil {
		return nil, err
	}
	if _, err := readQuotePolicy(func(k string) string { return values[k] }); err != nil {
		return nil, err
	}
	pc, err := readPersistenceConfig(func(k string) string { return values[k] }, values["LB_HUB_TOKEN"])
	if err != nil {
		return nil, err
	}
	if _, err = readMinuteRefresh(func(k string) string { return values[k] }, pc); err != nil {
		return nil, err
	}
	return values, nil
}

func readManagedConfig(r io.Reader) (map[string]string, error) {
	values, err := readManagedValues(r)
	if err != nil {
		return nil, err
	}
	return validateManagedValues(values)
}
func runManaged(path string, diagnostic bool, out io.Writer) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runManagedContext(ctx, path, diagnostic, out)
}
func runManagedContext(ctx context.Context, path string, diagnostic bool, out io.Writer) error {
	values, err := loadManagedConfig(path)
	if err != nil {
		return err
	}
	if diagnostic {
		return doctor(func(k string) string { return values[k] }, out)
	}
	return runRuntime(ctx, func(k string) string { return values[k] }, cliQuoteFactory, nil)
}
