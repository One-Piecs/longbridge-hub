#!/usr/bin/env python3
"""Independent real-vendor persistence gates; only a dedicated loopback Hub."""
import argparse
import datetime as dt
import getpass
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys
import time

# Reuse the original redacted, bounded HTTP transport and canonical hashes.
_spec = importlib.util.spec_from_file_location("cache_probe", Path(__file__).with_name("persistent-cache-probe.py"))
p = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p)

CASES = [(s, m) for s in ("SOXL.US", "SOXS.US") for m in ("all", "intraday")]
COUNTERS = ("history_wire", "wire", "hits", "gapFills", "tailMerges", "errors", "dirtyOverflow")
COUNT = 200


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def baseline_file(path, port):
    raw = path.read_bytes()
    require(len(raw) <= 1024 * 1024, "baseline too large")
    old = json.loads(raw)
    require(old.get("schema") == 1 and old.get("scope") == "history-only"
            and old.get("phase") == "cold" and old.get("verdict") == "PASS"
            and old.get("count") == COUNT and old.get("port") == port
            and p.evidence_verdict(old) == "PASS", "passing 200-row cold history-only baseline required")
    anchor = dt.datetime.strptime(old["anchor"], "%Y-%m-%dT%H:%M:%S")
    require(anchor.strftime("%H:%M:%S") == "15:30:00" and anchor.weekday() < 5
            and dt.datetime.now(p.ET) - anchor.replace(tzinfo=p.ET) >= dt.timedelta(hours=8),
            "completed full RTH anchor required")
    cases = {e["case"]: e["history"] for e in old["cases"]}
    at = int(anchor.replace(tzinfo=p.ET).timestamp())
    for s, m in CASES:
        b = cases[s + "/1m/" + m]
        require(b["count"] == COUNT and b["first"] == at - (COUNT - 1) * 60
                and b["last"] == at and b["sessions"] == {"Intraday": COUNT}
                and isinstance(b["sha256"], str) and len(b["sha256"]) == 64,
                "baseline must contain dense 200-row RTH windows")
    return at, cases, hashlib.sha256(raw).hexdigest()


def observe(probe, path, params):
    before = probe.health()
    data, ms = probe.get(path, params)
    after = probe.health()
    changes = {k: p.delta(before, after, k) for k in COUNTERS}
    require(changes["errors"] == 0 and changes["dirtyOverflow"] == 0,
            "persistence error or dirty overflow during sample")
    rows = p.canonical(data.get("candles"), params["session"])
    return rows, {**p.summary(rows), **changes, "ms": ms,
                  "source": data.get("source") if data.get("source") in ("upstream", "cache", "stream") else None,
                  "fresh": data.get("fresh") is True}


def history(probe, symbol, session, at, count):
    params = dict(symbol=symbol, session=session, period="1m", adjust="none",
                  mode="offset", contract="strict-v1", forward="false",
                  datetime=dt.datetime.fromtimestamp(at, p.ET).strftime("%Y-%m-%dT%H:%M:%S"),
                  count=count)
    rows, evidence = observe(probe, "/v1/kline/history", params)
    require([r["time"] for r in rows] == [at - (count - 1 - i) * 60 for i in range(count)]
            and all(r["session"] == "Intraday" for r in rows), "non-dense or mismatched historical page")
    require(all(r.get("quality") in (None, "") and r.get("revision") in (None, 0)
                and r.get("observedAt") in (None, "") for r in rows), "non-native history evidence")
    return rows, evidence


def gap(probe, at, cases, out):
    initial = probe.health()
    require(not any(initial[k] for k in ("hits", "pageWrites", "auditWrites", "gapFills", "tailMerges")),
            "gap test requires new isolated database and process")
    for symbol, session in CASES:
        key = symbol + "/1m/" + session
        entry = {"case": key, "status": "FAIL", "expected_missing_rows": 5,
                 "expected_overlap_rows": 2, "expected_vendor_rows_by_planner": 7}
        out["cases"].append(entry)
        # Index 0..94 and 100..199; the five missing minutes are internal.
        left, entry["left"] = history(probe, symbol, session, at - 105 * 60, 95)
        require(entry["left"]["history_wire"] == 1 and entry["left"]["hits"] == 0
                and entry["left"]["gapFills"] == 0, "left seed is not cold")
        right, entry["right"] = history(probe, symbol, session, at, 100)
        require(entry["right"]["history_wire"] == 1 and entry["right"]["hits"] == 0
                and entry["right"]["gapFills"] == 0, "right seed is not cold")
        rows, entry["merged"] = history(probe, symbol, session, at, COUNT)
        require(rows[:95] == left and rows[100:] == right, "merged seed values changed")
        require(entry["merged"]["sha256"] == cases[key]["sha256"], "merged data differs from full cold baseline")
        require(entry["merged"]["gapFills"] == 1 and entry["merged"]["history_wire"] == 1
                and entry["merged"]["hits"] == 1, "incremental gap planner did not complete exactly once")
        rows2, entry["replay"] = history(probe, symbol, session, at, COUNT)
        require(rows2 == rows and entry["replay"]["history_wire"] == 0
                and entry["replay"]["hits"] == 1 and entry["replay"]["gapFills"] == 0,
                "merged coverage not reusable")
        entry["status"] = "PASS"
        print(key, "PASS gap=5 overlap=2", "merged_ms=" + str(entry["merged"]["ms"]),
              "replay_ms=" + str(entry["replay"]["ms"]), flush=True)
        time.sleep(0.4)
    return "PASS"


def latest(probe, out, symbol, session):
    entry = {"case": symbol + "/1m/" + session, "status": "INCONCLUSIVE",
             "expected_tail_rows_by_planner": 20}
    out["cases"].append(entry)
    params = dict(symbol=symbol, session=session, period="1m", adjust="none")
    seed, entry["seed"] = observe(probe, "/v1/kline", dict(params, count=60))
    # Current pilot requires dense, single-session raw rows and an active tail.
    # Do not claim a failed optimization if the seed crosses a session boundary.
    now = time.time()
    if (len(seed) != 60 or len({r["session"] for r in seed}) != 1
            or any(b["time"] - a["time"] != 60 for a, b in zip(seed, seed[1:]))
            or any(r.get("quality") not in (None, "") or r.get("revision") not in (None, 0)
                   or r.get("observedAt") not in (None, "") for r in seed)
            or seed[-1]["time"] < now - 15 * 60
            or entry["seed"]["wire"] != 1 or entry["seed"]["source"] != "upstream"):
        entry["reason"] = "seed not an active dense single-session raw vendor page"
        return "INCONCLUSIVE"
    cut = time.time()
    normal, entry["normal"] = observe(probe, "/v1/kline", dict(params, count=40))
    fresh, entry["fresh_snapshot"] = observe(probe, "/v1/kline", dict(params, count=40, fresh="1"))
    entry["closed_overlap"] = p.closed_overlap(normal, fresh, "1m", cut)
    comparison = entry["closed_overlap"]
    if (entry["fresh_snapshot"]["source"] != "upstream" or not entry["fresh_snapshot"]["fresh"]
            or entry["fresh_snapshot"]["wire"] != 1 or comparison["mismatches"]):
        entry["status"] = "FAIL"
    elif (len(normal) != 40 or len(fresh) != 40 or comparison["compared"] < 38
          or entry["normal"]["tailMerges"] != 1 or entry["normal"]["hits"] != 1
          or entry["normal"]["wire"] != 1 or entry["normal"]["source"] != "upstream"):
        entry["reason"] = "tail merge or closed overlap not established"
    else:
        entry["status"] = "PASS"
    print(entry["case"], entry["status"], "tail_merges=" + str(entry["normal"]["tailMerges"]),
          "closed_compared=" + str(comparison["compared"]), flush=True)
    return entry["status"]


def database_counts(path):
    path = path.resolve(strict=True)
    require(path.name == "market-advanced-test.db", "only dedicated market-advanced-test.db allowed")
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=3) as con:
        # A read transaction gives one consistent view of all counts.
        con.execute("BEGIN")
        out = {k: con.execute("SELECT COUNT(*) FROM " + k).fetchone()[0]
               for k in ("series_state", "candle_bars", "candle_coverage", "candle_pages")}
        out["active"] = con.execute("SELECT active FROM cache_run WHERE id=1").fetchone()[0]
        con.rollback()
    return out


def crash_check(probe, at, cases, out, gap_evidence, db):
    old = json.loads(gap_evidence.read_text(encoding="utf-8"))
    require(old.get("mode") == "gap" and old.get("verdict") == "PASS"
            and old.get("baseline_sha256") == out["baseline_sha256"]
            and old.get("port") == out["port"]
            and [e.get("case") for e in old.get("cases", [])] ==
                [s + "/1m/" + m for s, m in CASES]
            and all(e.get("status") == "PASS" for e in old["cases"]),
            "matching passing gap report required")
    out["database_before"] = database_counts(db)
    counts = out["database_before"]
    require(counts["active"] == 1 and counts["candle_bars"] >= 800
            and counts["candle_coverage"] == 0 and counts["candle_pages"] == 0,
            "startup did not demonstrate retained rows and revoked proof")
    for symbol, session in CASES:
        key = symbol + "/1m/" + session
        entry = {"case": key, "status": "FAIL"}
        out["cases"].append(entry)
        rows, entry["revalidated"] = history(probe, symbol, session, at, COUNT)
        require(entry["revalidated"]["sha256"] == cases[key]["sha256"]
                and entry["revalidated"]["history_wire"] == 1 and entry["revalidated"]["hits"] == 0,
                "unproven data reused or vendor evidence differs")
        replay, entry["replay"] = history(probe, symbol, session, at, COUNT)
        require(rows == replay and entry["replay"]["history_wire"] == 0
                and entry["replay"]["hits"] == 1, "revalidated proof not reusable")
        entry["status"] = "PASS"
        print(key, "PASS revalidate=1 replay=0", flush=True)
    out["database_after"] = database_counts(db)
    require(out["database_after"]["candle_coverage"] >= 4, "proof not re-established")
    assert_same_storage_scope(counts, out["database_after"])
    return "PASS"


def assert_same_storage_scope(before, after):
    # Revalidation reads the identical already-stored 200-row windows.
    # An increase in rows or series means same-scope reuse was not established.
    require(before["series_state"] == after["series_state"]
            and before["candle_bars"] == after["candle_bars"],
            "revalidation changed stored row or series cardinality; scope reuse not established")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", required=True, choices=("gap", "latest", "crash-check"))
    ap.add_argument("--confirm-dedicated", action="store_true")
    ap.add_argument("--confirm-test-process-killed", action="store_true")
    ap.add_argument("--port", type=int, default=44131)
    ap.add_argument("--baseline", type=Path)
    ap.add_argument("--gap-evidence", type=Path)
    ap.add_argument("--db", type=Path)
    ap.add_argument("--symbol", choices=("SOXL.US", "SOXS.US"), default="SOXL.US")
    ap.add_argument("--session", choices=("all", "intraday"), default="all")
    ap.add_argument("--output", required=True, type=Path)
    args = ap.parse_args()
    if not args.confirm_dedicated or args.port != 44131:
        ap.error("dedicated test Hub on port 44131 required")
    if args.output.exists():
        ap.error("refusing to overwrite evidence")
    if args.mode != "latest" and args.baseline is None:
        ap.error("gap/crash-check requires passing v2 cold history baseline")
    if args.mode == "crash-check" and not (args.confirm_test_process_killed and args.gap_evidence and args.db):
        ap.error("explicit test process kill confirmation, gap evidence and dedicated DB required")
    out = {"schema": 1, "mode": args.mode, "port": args.port,
           "utc": dt.datetime.now(dt.timezone.utc).isoformat(), "cases": []}
    token = os.environ.get("LB_HUB_API_TOKEN")
    if token is None:
        token = getpass.getpass("Dedicated Hub API token (empty if unprotected): ")
    probe = p.Probe(args.port, token)
    try:
        out["initial_health"] = probe.health()
        if args.mode != "latest":
            at, cases, out["baseline_sha256"] = baseline_file(args.baseline, args.port)
        if args.mode == "gap":
            out["verdict"] = gap(probe, at, cases, out)
        elif args.mode == "latest":
            out["verdict"] = latest(probe, out, args.symbol, args.session)
        else:
            out["operator_confirmed_abnormal_exit"] = True
            out["verdict"] = crash_check(probe, at, cases, out, args.gap_evidence, args.db)
        out["final_health"] = probe.health()
    except (RuntimeError, ValueError, OSError, KeyError, TypeError, sqlite3.Error) as e:
        out["error"] = str(e) if type(e) is RuntimeError else type(e).__name__
        out["verdict"] = "FAIL"
    finally:
        out["market_requests"] = probe.market_requests
        out.setdefault("verdict", "FAIL")
        with args.output.open("x", encoding="utf-8") as f:
            json.dump(out, f, indent=2, allow_nan=False)
            f.write("\n")
    print("mode:", args.mode, "verdict:", out["verdict"], "market requests:", probe.market_requests)
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[out["verdict"]]


if __name__ == "__main__":
    sys.exit(main())
