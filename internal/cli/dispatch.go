// Package cli parses command arguments and delegates to supplied operations.
// It has no runtime, SDK or database dependencies and never exits the host.
package cli

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
)

// The command composition root supplies all operations. Preserve existing
// command paths/exit codes until the production command consolidation.
type Commands struct {
	Serve         func(context.Context) error
	Managed       func(context.Context, string, bool, io.Writer) error
	Auth          func(context.Context, io.Writer, string) error
	Child         func(context.Context, string, io.Reader) error
	Permissions   func(string, io.Writer) int
	Status        func(string, io.Writer) int
	Quiescent     func(string) error
	Version       func(io.Writer) error
	Doctor        func(io.Writer) error
	Audit         func(io.Writer) error
	TradeProbe    func(context.Context, []string, io.Writer) error
	SchemaVersion int
}

func Dispatch(ctx context.Context, args []string, in io.Reader, out io.Writer, c Commands) (int, error) {
	finish := func(e error) (int, error) {
		if e != nil {
			return 1, e
		}
		return 0, nil
	}
	if len(args) == 0 {
		return finish(c.Serve(ctx))
	}
	switch args[0] {
	case "serve-child":
		if len(args) != 3 || args[1] != "--env-file" {
			return finish(fmt.Errorf("usage: serve-child --env-file ABS_PATH"))
		}
		return finish(c.Child(ctx, args[2], in))
	case "auth":
		path := ""
		if len(args) == 3 && args[1] == "--env-file" {
			path = args[2]
			if !filepath.IsAbs(path) {
				return finish(fmt.Errorf("auth requires an absolute env-file path"))
			}
		} else if len(args) != 1 {
			return finish(fmt.Errorf("usage: longbridge-hub-v3 auth [--env-file ABS_PATH]"))
		}
		return finish(c.Auth(ctx, out, path))
	case "permissions", "status", "quiescent":
		if len(args) == 3 && args[1] == "--env-file" {
			switch args[0] {
			case "permissions":
				return c.Permissions(args[2], out), nil
			case "status":
				return c.Status(args[2], out), nil
			default:
				return finish(c.Quiescent(args[2]))
			}
		}
	case "serve", "doctor":
		if len(args) == 3 && args[1] == "--env-file" {
			return finish(c.Managed(ctx, args[2], args[0] == "doctor", out))
		}
		if len(args) == 1 {
			if args[0] == "serve" {
				return finish(c.Serve(ctx))
			}
			return finish(c.Doctor(out))
		}
	case "serve-config", "doctor-config":
		if len(args) == 2 {
			return finish(c.Managed(ctx, args[1], args[0] == "doctor-config", out))
		}
	case "version":
		if len(args) == 1 {
			return finish(c.Version(out))
		}
	case "schema-version":
		if len(args) == 1 {
			_, e := fmt.Fprintln(out, c.SchemaVersion)
			return finish(e)
		}
	case "candle-sdk-audit":
		if len(args) == 1 {
			return finish(c.Audit(out))
		}
	case "trade-probe":
		return finish(c.TradeProbe(ctx, args[1:], out))
	}
	return finish(fmt.Errorf("usage: longbridge-hub-v3 [serve|auth|version|doctor|schema-version|candle-sdk-audit|trade-probe FLAGS|serve-config ABS_PATH|doctor-config ABS_PATH]"))
}
