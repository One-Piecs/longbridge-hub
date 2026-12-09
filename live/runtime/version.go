package runtime

import (
	"encoding/json"
	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/longbridge/openapi-go/quote"
	"io"
	"runtime"
	"runtime/debug"
)

// Offline build identity; never invokes configuration, OAuth or storage.
func writeVersion(w io.Writer) error {
	type info struct {
		Module             string `json:"module"`
		GOOS               string `json:"goos"`
		GOARCH             string `json:"goarch"`
		CGO                string `json:"cgo"`
		Schema             int    `json:"schema"`
		FactorSchema       int    `json:"factor_schema"`
		Commit             string `json:"commit"`
		ProfileExtension   bool   `json:"profile_extension"`
		ProfilePatchSHA256 string `json:"profile_patch_sha256,omitempty"`
	}
	_, extended := any((*quote.QuoteContext)(nil)).(rawProfileSDK)
	v := info{GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, Schema: doctorSchemaVersion, FactorSchema: adjustment.RegistrySchemaVersion, ProfileExtension: extended}
	if extended {
		v.ProfilePatchSHA256 = profilePatchSHA256
	}
	if b, ok := debug.ReadBuildInfo(); ok {
		v.Module = b.Path
		for _, s := range b.Settings {
			switch s.Key {
			case "CGO_ENABLED":
				v.CGO = s.Value
			case "vcs.revision":
				v.Commit = s.Value
			}
		}
	}
	return json.NewEncoder(w).Encode(v)
}

// Set by the default deployment builder using the verified SDK patch inputs.
var profilePatchSHA256 string
