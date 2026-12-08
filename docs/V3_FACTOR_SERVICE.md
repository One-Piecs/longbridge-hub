# Owner-supplied V3 factors

Import an independently pinned FactorSet JSON (not an adjustment.Record) using
persist/cmd/hub-factor-import. Required -data existing private owner directory,
-file, -sha256, -scope, -factor-source, -permit-import. Input must contain real
authority/evidence supplied by the owner. No corporate action retrieval or
automatic factor construction. Validated before registry creation, exclusive
owner lock, registration timestamp supplied locally, idempotent exact import.
Outputs registered record JSON and its SHA-256 on stderr. Do not import
fabricated factor bands or assume factor 1 for unknown actions.

To expose factors for the same dataset scope from persistent live, explicitly
set LB_HUB_FACTOR_SOURCE to the actual registered source before startup;
existing factors.db under the market owner directory is required. For offline
hub-cache use -factor-source. Disabled by default. GET /v3/factors?symbol=AAPL.US
optionally &basis=... selects latest locally registered or exact basis.
Bearer required, owner scope/source/raw basis fixed, regular raw 1m only.
No caller scope/source override, no writes, provider calls or quota consumption.
Four concurrent reads, 3s context, <=1 MiB response, no-store; exact JSON bytes
and X-Factor-SHA256 header. 404 unavailable, 501 disabled, 429 busy, 503 read
failure. Digest binds bytes, not independent authority; authenticated owner
is the trust boundary. Registry opened read-only for service lifetime.
Stop the owner before importing a new record. No automatic reload or
historical availability guarantee.

### Native daily records

The factor endpoint accepts an optional `period=1m|1d` (default 1m). The registry lookup and response must match the requested raw period exactly; no minute-to-daily substitution or fallback. Register a period-specific factor record with the existing import tool and populate the native daily cache through an explicitly authorized history workflow. The daily snapshot/revision endpoints already accept `period=1d`. No automatic history fill or provider call is introduced by factor reads. The synthetic SQLite/HTTP contract exercises daily revision and exact factor digest separately from minute history.

### Longer native daily cache snapshots

Only GET /v3/snapshot with period=1d, session=regular and adjustment=none accepts up to 730 elapsed days. All other history routes, including POST /v3/sync, retain the 31-day bound. Each page is pinned to the same existing storage cursor; no provider I/O or calendar coverage claim. A synthetic multi-page contract inserts a revision between pages and verifies that the pinned response remains unchanged.

### Conditional native weekly/monthly cache projection

Factor registration/export and GET /v3/factors now accept 1w and 1M. Raw regular snapshots allow the same 730-day cache-only bound as daily. Whole native bars require owner-supplied explicit CloseAt, received no earlier than that boundary, no overlapping bars and containment in one exact factor band. Missing or crossing boundaries reject the whole projection; the owner must supply a correctly adjusted native period or another proven source, never apply one arbitrary factor across a corporate action. The provider date-source and sync workflow are unchanged; they do not establish these boundaries. The contract fixture uses synthetic explicit bounds, not trading-calendar proof. No automatically acquired weekly/monthly data is enabled.

### Shanghai and Shenzhen stock cache contract

The existing canonical `600519.SH` and `000001.SZ` identities are covered by separate synthetic SQLite/HTTP minute fixtures. No provider endpoints, entitlement rules, calendar claims, index eligibility or factor acquisition are added. Raw bars and registered factors must match symbol, period, scope, basis and regular session exactly.

### Conditional US extended-session minute cache

GET /v3/factors accepts session=regular (default) or session=all for US 1m only. Factor registration/export and projection use the exact session identity; the existing snapshot and revisions routes already bind the session in the cursor. Export with -session all. The synthetic fixture uses separate regular/all records in the same SQLite store. Provider date-source and sync remain regular-only; no automatic extended-hours acquisition or overnight coverage guarantee is added. An owner must supply independently authorized raw observations and a corresponding factor record.
