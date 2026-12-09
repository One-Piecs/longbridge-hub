//go:build !hub_native_sdk

package longbridge

// The stock SDK does not expose the verified socket epoch. Its Provider
// deliberately does not implement the optional desktop trade interface.
func bindDesktopTrades(_ *Provider) {}
