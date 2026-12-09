# Raw quote profile SDK candidate

The public v0.33.0 SDK loses provider package names, descriptions, validity
dates and market warnings. Its nested Limit/Burst fields do not exist in
the upstream package protobuf. The Hub's standard build still uses the
unchanged pinned SDK and does not advertise raw profile or refresh.

This isolated test materializes a checksum-verified copy of the SDK and
adds a minimal explicit profile mapping and two methods: RawQuoteProfile
(no I/O, detached original startup response) and RefreshQuoteProfile
(existing WS client only; no lazy dial). The Hub detects these methods
through a typed interface. It never calls them in HTTP-only mode.

Run: `bash deploy/v3/sdk-profile-candidate/test.sh` (Go 1.24, Python 3,
Linux development CI). It modifies neither the module cache nor tracked
go.mod/go.sum, and discards the candidate binary. No upstream provider
is contacted. This is an engineering candidate, not a release dependency.
Adopt via an audited upstream SDK change or a maintained, pinned fork
after native and real provider acceptance. No automatic production patch.
