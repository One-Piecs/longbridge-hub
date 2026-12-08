# Longbridge Hub v3.0.0-alpha.1

Development prerelease, **not a production replacement for V2**. V2 remains
the stable Latest release. This release is built from the independently
tested feature baseline 4edf7754a960dd3a9ce13ab0cfce4938e574afc5 plus release packaging only.

- Cache-only v3 snapshot/revision cursor and WebSocket replay.
- SQLite persistence, explicit local owner lock, bounded local safety budget.
- Explicit factor registration/import/export and opt-in authenticated
  factor service for OpenBar. No authoritative provider factor acquisition
  or inferred factors. No automatic provider history sync.
- Compatible with the OpenBar experimental V3 research modes; the default
  OpenBar V2 path remains unchanged.

Archives contain hub-cache, hub-live, hub-factor-export/import, hub-maintain,
hub-research-export/plan, source identity and LICENSE. Linux amd64, Windows
amd64, Darwin arm64 cross-builds are not a claim of live runtime validation.
Verify SHA256SUMS before extraction. Use a trusted private data directory
and explicit authorized scope/token. See docs/V3_FACTOR_SERVICE.md and
docs/V3_FACTOR_AUTHORITY_AUDIT.md in source. Never run two owners on the same
account/data directory. No provider or trading operation is performed by CI.
