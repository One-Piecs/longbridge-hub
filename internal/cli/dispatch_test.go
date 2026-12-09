package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"testing"
)

func TestCommandCompatibility(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.env")
	type invocation struct {
		name   string
		args   []string
		doctor bool
	}
	var got invocation
	wantErr := errors.New("fixture")
	c := Commands{
		Serve: func(context.Context) error { got = invocation{name: "serve"}; return nil },
		Managed: func(_ context.Context, p string, d bool, _ io.Writer) error {
			got = invocation{"managed", []string{p}, d}
			return nil
		},
		Auth: func(_ context.Context, _ io.Writer, p string) error {
			got = invocation{"auth", []string{p}, false}
			return nil
		},
		Child: func(_ context.Context, p string, _ io.Reader) error {
			got = invocation{"child", []string{p}, false}
			return nil
		},
		Permissions: func(p string, _ io.Writer) int { got = invocation{"permissions", []string{p}, false}; return 2 },
		Status:      func(p string, _ io.Writer) int { got = invocation{"status", []string{p}, false}; return 2 },
		Quiescent:   func(p string) error { got = invocation{"quiescent", []string{p}, false}; return wantErr },
		Version:     func(io.Writer) error { got = invocation{name: "version"}; return nil },
		Doctor:      func(io.Writer) error { got = invocation{name: "doctor"}; return nil },
		Audit:       func(io.Writer) error { got = invocation{name: "audit"}; return nil },
		TradeProbe: func(_ context.Context, args []string, _ io.Writer) error {
			got = invocation{"trade", args, false}
			return nil
		},
		SchemaVersion: 6,
	}
	for _, tc := range []struct {
		args   []string
		want   invocation
		code   int
		bad    bool
		output string
	}{
		{nil, invocation{name: "serve"}, 0, false, ""},
		{[]string{"serve"}, invocation{name: "serve"}, 0, false, ""},
		{[]string{"serve", "--env-file", path}, invocation{"managed", []string{path}, false}, 0, false, ""},
		{[]string{"serve-config", path}, invocation{"managed", []string{path}, false}, 0, false, ""},
		{[]string{"doctor-config", path}, invocation{"managed", []string{path}, true}, 0, false, ""},
		{[]string{"doctor", "--env-file", path}, invocation{"managed", []string{path}, true}, 0, false, ""},
		{[]string{"doctor"}, invocation{name: "doctor"}, 0, false, ""},
		{[]string{"auth"}, invocation{"auth", []string{""}, false}, 0, false, ""},
		{[]string{"auth", "--env-file", path}, invocation{"auth", []string{path}, false}, 0, false, ""},
		{[]string{"auth", "--env-file", "relative"}, invocation{}, 1, true, ""},
		{[]string{"serve-child", "--env-file", path}, invocation{"child", []string{path}, false}, 0, false, ""},
		{[]string{"permissions", "--env-file", path}, invocation{"permissions", []string{path}, false}, 2, false, ""},
		{[]string{"status", "--env-file", path}, invocation{"status", []string{path}, false}, 2, false, ""},
		{[]string{"quiescent", "--env-file", path}, invocation{"quiescent", []string{path}, false}, 1, true, ""},
		{[]string{"version"}, invocation{name: "version"}, 0, false, ""},
		{[]string{"candle-sdk-audit"}, invocation{name: "audit"}, 0, false, ""},
		{[]string{"trade-probe", "-symbol", "AAPL.US"}, invocation{"trade", []string{"-symbol", "AAPL.US"}, false}, 0, false, ""},
		{[]string{"schema-version"}, invocation{}, 0, false, "6\n"},
		{[]string{"serve", "--wrong", path}, invocation{}, 1, true, ""},
		{[]string{"version", "extra"}, invocation{}, 1, true, ""},
		{[]string{"unknown"}, invocation{}, 1, true, ""},
	} {
		got = invocation{}
		var out bytes.Buffer
		code, e := Dispatch(context.Background(), tc.args, bytes.NewReader(nil), &out, c)
		if code != tc.code || (e != nil) != tc.bad || !reflect.DeepEqual(got, tc.want) || out.String() != tc.output {
			t.Fatal(tc.args, got, code, e, out.String())
		}
	}
}
