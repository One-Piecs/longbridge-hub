# AGENTS.md — Longbridge Hub V3

Longbridge Hub V3 is a clean-room, local-first, read-only Go market data hub for OpenBar and other clients. The root module contains the core and storage contracts; `persist/` is the SQLite driver module; `live/` is the official Longbridge SDK adapter module. These are development baselines, not a production release. Work on `v3` or focused branches from it; preserve V2 `main`.

## Default Workflow: Use pstack (poteto-mode)

Before investigating code, fixing bugs, reviewing changes, implementing features or shipping, load the **pstack** (`poteto-mode`) skill and use its playbook as the primary working method. If the skill is not installed or accessible, disclose that limitation and follow the principles and checklist below directly; never claim it was loaded when it was not.

Choose the appropriate playbook before editing: Investigation, Bug fix, Perf issue, Feature, Refactoring, Shipping, or Opening a PR.

- **Fix Root Causes** — reproduce first, trace the first incorrect decision, and correct the violated invariant rather than adding surface guards.
- **Explain the Number** — measure with representative fixtures, hardware, versions, workload and p50/p95/p99 or other relevant metrics. Profile before optimizing; never invent performance claims.
- **Subtract Before You Add** — remove redundant logic, requests and abstractions. Prefer one simple authoritative path and a modular monolith over unnecessary services.
- **Build the Lever** — turn repeatable repros, SQL checks, fault injection and operational diagnostics into runnable tests/scripts/CLIs.
- **Prove It Works** — inspect the real diff, execute the relevant tests and binary, and verify actual behavior. Separate source written, locally tested, CI verified and live verified.
- **Encode Lessons in Structure** — translate recurring failures into invariants, regression tests, constraints, linters or CI gates instead of more prose.

### Task execution checklist

1. Read the applicable design and acceptance documents, inspect the current branch/diff, select a playbook and identify the invariant or acceptance criterion.
2. For bugs, reproduce with a minimal deterministic fixture before fixing; for features, define the contract, failure modes and acceptance tests first; for investigations, separate observations from hypotheses.
3. Make the smallest coherent change at the correct layer. Include a regression test; verify concurrency, cancellation, storage and protocol semantics where affected.
4. Run the targeted checks, then relevant module-wide checks. If a check cannot run, record the exact blocker and remaining risk; a schema-only test is not a driver integration test and a successful compile is not a live test.
5. Run `/deslop` if available (otherwise manually remove filler, redundant comments, dead code and temporary artifacts). Review `git diff --check` and the actual diff.
6. Update applicable contracts and `docs/ACCEPTANCE.md` only with evidence. Report changed paths, tests/commands and outcomes, limitations and migration impact. Do not mark unverified work DONE.

## Fast Commands

Run from repository root unless otherwise noted. These commands reflect the current V3 modules; do not copy OpenBar's `work/`, Pine or UI test commands.

```sh
# Core: deterministic offline tests (no brokerage credentials)
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
go build -o bin/hub-demo ./cmd/hub-demo

# Targeted regression
go test -count=1 ./hub ./storage
go test -race -count=1 ./hub ./storage

# Schema check (not a Go driver test)
python3 scripts/check-schema.py

# SQLite integration: first dependency fetch may require network
(cd persist && go mod tidy && go test -race -count=1 ./... && go vet ./... && go build ./cmd/hub-cache-demo)

# Official SDK: compile/test only; never start real authentication in default tests
(cd live && go mod tidy && go test -count=1 ./... && go vet ./... && go build .)

git diff --check
git status --short
```

Go versions: root/persist require Go 1.23+; live requires Go 1.24+ (or higher if pinned dependencies require it). CI currently uses Go 1.24.x; see `.github/workflows/v3-ci.yml`. Inspect and commit necessary dependency lockfile changes when dependencies change. Do not claim a test was run simply because it appears in this list.

## Non-Negotiable Repository Invariants

1. **Read-only, explicit owner.** No trading, order, position or asset APIs. One designated upstream connection owner per account; never silently start another owner when a remote Hub is unavailable. Track connection epochs and reconcile desired/actual subscriptions; enforce actual provider capacity, not a guessed global constant.
2. **Data truth and identity.** Never fabricate bars, volume, permissions, coverage or confirmation. Distinguish provider, instrument, period, session, adjustment, calendar/basis and entitlement scope. Preserve decimal precision; distinguish event, received, adopted and bar close times. Unknown is a valid state. No silent mixing of sources or incompatible datasets.
3. **Durability and replay.** SQLite WAL on local storage, bounded queues, atomic data/revision/outbox commits, idempotent updates and durable cursors. Never mark failed or partial writes as complete; preserve immutable versions and pinned research data. Coverage requires positive evidence, not counts or min/max timestamps. No destructive migrations without a tested recovery path.
4. **Market semantics.** Respect authoritative calendars, DST, holidays, half days, lunch, auctions, overnight trading-day ownership and instrument/session permissions. Do not use cumulative daily quote volume as minute volume. Separate no trades, closed market, halt, gap and unknown. Confirmed bars and higher timeframes must not leak future information.
5. **Offline deterministic tests.** Default tests must not call Longbridge or other real external services. Use synthetic, permission-safe fixtures, fake providers and controlled clocks; live smoke is explicit opt-in (standardize on `LB_HUB_LIVE=1` when implemented), requires user-authorized credentials and must not interfere with the designated owner. Test duplicates, reorder, disconnect, slow consumers, storage failure, calendar boundaries and revision handling for affected modules.
6. **Bounded resources and measurable performance.** Bound queues, caches, requests and retries. Respect per-command quotas and cancellation, apply backpressure, and never silently drop critical durable events. Prove optimization claims with repeatable benchmarks. Do not introduce Redis, Kafka, Kubernetes or a new dependency without a demonstrated need and design review.
7. **Security and data licensing.** Default loopback, authenticated access, least privilege and redacted logs. Never commit tokens, account identifiers, real licensed data, DB/WAL files, or secrets. Remote access must be explicit, encrypted and policy-gated. Verify market data retention/export/redistribution rights separately from MIT source licensing; review dependency licenses and checksums.
8. **OpenBar contract boundary.** Hub owns market data, revisions and quality; OpenBar owns Chan, Wave, Fusion, Pine and analysis snapshots. Keep embedded Go and remote API semantics consistent; preserve documented versioned compatibility and explicit failure states. A chart may display stale cached data but must not treat it as a fresh confirmed signal. Historical reconstruction is not point-in-time observation.
9. **Cross-platform parity.** Target macOS, Windows and Linux. Check paths, file ACLs, locks, timezones, shutdown and database recovery. Use pure-Go dependencies where practical. Compile, CI and runtime verification are distinct.
10. **Branch and release hygiene.** One focused problem per PR; use separate worktrees for concurrent tasks. Never modify `main`, existing tags, force-push, publish a release or merge without explicit authorization. Keep generated binaries, scratch tests, cache data and diagnostic dumps out of commits. Follow P0 acceptance gates before claiming V3 can replace V2.

## Source of Truth

- `docs/ARCHITECTURE.md`, `docs/DATA_SEMANTICS.md`: boundaries and canonical semantics.
- `docs/STORAGE.md`, `docs/PROVIDER.md`: persistence, upstream lifecycle and synchronization.
- `docs/API_SPEC.md`, `docs/OPENBAR_INTEGRATION.md`: external and embedded contracts.
- `docs/SECURITY.md`, `docs/TEST_PLAN.md`, `docs/ACCEPTANCE.md`: security, testing and release gates.

If the documents and code disagree, reproduce and resolve the discrepancy explicitly. Do not silently weaken an invariant or rewrite acceptance status to match incomplete code.

Workflow adapted from [OpenBar AGENTS.md](https://github.com/margbug01/OpenBar/blob/main/AGENTS.md) (blob `d0b8add3b0f64f00b2dac19e0a722709a416c21a`), with Hub-specific commands and invariants.
