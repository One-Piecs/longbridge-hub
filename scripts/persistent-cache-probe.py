#!/usr/bin/env python3
"""Read-only, bounded, redacted acceptance probe for a dedicated test Hub."""
import argparse
import collections
import datetime as dt
import getpass
import hashlib
import json
import math
import os
from pathlib import Path
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

FIELDS = ("time", "timestamp", "session", "open", "high", "low", "close",
          "volume", "turnover", "quality", "revision", "observedAt")
ET = ZoneInfo("America/New_York")
CASES = [(s, p, m) for s in ("SOXL.US", "SOXS.US")
         for p in ("1m", "5m") for m in ("all", "intraday")]


def canonical(rows, session):
    if not isinstance(rows, list):
        raise ValueError("invalid candles array")
    out = []
    last = 0
    for row in rows:
        ts = row.get("time")
        if type(ts) is not int or ts <= last:
            raise ValueError("non-increasing or duplicate timestamp")
        last = ts
        label = row.get("session")
        if label not in ("Intraday", "Pre", "Post", "Overnight"):
            raise ValueError("unknown session")
        if session == "intraday" and label != "Intraday":
            raise ValueError("RTH session leak")
        stamp = dt.datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
        if stamp.tzinfo is None or stamp.timestamp() != ts:
            raise ValueError("timestamp mismatch")
        o, h, l, c = (row[k] for k in ("open", "high", "low", "close"))
        if not all(type(x) in (int, float) and math.isfinite(x) and x > 0
                   for x in (o, h, l, c)) or l > min(o, c) or h < max(o, c):
            raise ValueError("invalid OHLC")
        if type(row.get("volume")) is not int or row["volume"] < 0:
            raise ValueError("invalid volume")
        turnover = row.get("turnover")
        if turnover is not None and (type(turnover) not in (int, float)
                                     or not math.isfinite(turnover) or turnover < 0):
            raise ValueError("invalid turnover")
        out.append({k: row.get(k) for k in FIELDS})
    return out


def digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def summary(rows):
    return {"count": len(rows), "first": rows[0]["time"] if rows else None,
            "last": rows[-1]["time"] if rows else None, "sha256": digest(rows),
            "sessions": dict(collections.Counter(r["session"] for r in rows))}


def closed_overlap(a, b, period, cut):
    cutoff = int(cut) - int(period[:-1]) * 60 - 15
    x = {r["time"]: r for r in a if r["time"] <= cutoff}
    y = {r["time"]: r for r in b if r["time"] <= cutoff}
    ids = sorted(x.keys() & y.keys())
    return {"compared": len(ids), "mismatches": sum(x[i] != y[i] for i in ids),
            "only_normal": len(x.keys() - y.keys()),
            "only_fresh": len(y.keys() - x.keys())}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Probe:
    def __init__(self, port, token):
        self.base = "http://127.0.0.1:" + str(port)
        self.token = token
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        self.market_requests = 0

    def get(self, path, params=None):
        if path != "/health":
            self.market_requests += 1
            if self.market_requests > 24:
                raise RuntimeError("request budget exhausted")
        url = self.base + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        req = urllib.request.Request(url, headers={"Authorization": "Bearer " + self.token}
                                     if self.token else {})
        start = time.perf_counter()
        try:
            with self.opener.open(req, timeout=15) as resp:
                raw = resp.read(4 * 1024 * 1024 + 1)
        except urllib.error.HTTPError as e:
            # Never print upstream response bodies, auth headers or account data.
            raise RuntimeError("HTTP " + str(e.code) + " at " + path) from None
        if len(raw) > 4 * 1024 * 1024:
            raise RuntimeError("response exceeds limit")
        return json.loads(raw), round((time.perf_counter() - start) * 1000, 3)

    def health(self):
        data, _ = self.get("/health")
        up, p = data.get("upstream", {}), data.get("persistence", {})
        limiter = data.get("rateLimiter", {})
        if data.get("status") != "ok" or not up.get("ready") or up.get("status") != "connected":
            raise RuntimeError("upstream not connected")
        if not p.get("ready") or p.get("unsafe") or p.get("dirtyPending"):
            raise RuntimeError("persistent cache unavailable or dirty")
        if not data.get("historyContract", {}).get("strictReady"):
            raise RuntimeError("verified history cursor not enabled")
        if data.get("historyGuard", {}).get("active") or limiter.get("backoffUntil", 0) > time.time() * 1000:
            raise RuntimeError("history quota guard or backoff active")
        if data.get("subscriptions", {}).get("connectedClients", 0):
            raise RuntimeError("test instance has connected streaming clients")
        return {"uptime": data.get("uptimeSec"), "epoch": up.get("epoch", 0),
                "history_wire": limiter.get("historyWireTokensUsed", 0),
                "wire": limiter.get("wireTokensConsumed", 0),
                **{k: p.get(k, 0) for k in ("hits", "misses", "pageHits", "pageWrites",
                    "gapFills", "tailMerges", "auditWrites", "errors", "dirtyOverflow")}}


def delta(before, after, field):
    if before["epoch"] != after["epoch"] or after[field] < before[field]:
        raise RuntimeError("epoch/counter changed during measurement")
    return after[field] - before[field]


def run(args, probe, baseline, evidence):
    first = probe.health()
    evidence["initial_health"] = first
    if args.phase == "cold" and any(first[k] for k in ("hits", "pageWrites", "auditWrites")):
        raise RuntimeError("cold phase requires fresh dedicated instance/database")
    for symbol, period, session in CASES:
        key = "/".join((symbol, period, session))
        entry = {"case": key}
        evidence["cases"].append(entry)
        params = dict(symbol=symbol, period=period, session=session, adjust="none",
                      mode="offset", contract="strict-v1", datetime=args.anchor, count=args.count,
                      forward="false")
        before = probe.health()
        data, elapsed = probe.get("/v1/kline/history", params)
        after = probe.health()
        rows = canonical(data.get("candles"), session)
        entry["history"] = summary(rows)
        entry["history"].update(ms=elapsed, wire=delta(before, after, "history_wire"),
                                hits=delta(before, after, "hits"))
        expected = int(dt.datetime.fromisoformat(args.anchor).replace(tzinfo=ET).timestamp())
        full = len(rows) == args.count and rows[-1]["time"] == expected
        if args.phase == "cold":
            entry["history_status"] = "PASS" if full and entry["history"]["wire"] == 1 else "INCONCLUSIVE"
        else:
            old = baseline[key]
            same = entry["history"]["sha256"] == old["history"]["sha256"]
            if old["history_status"] != "PASS" or not full:
                entry["history_status"] = "INCONCLUSIVE"
            elif not same:
                entry["history_status"] = "FAIL"
            elif entry["history"]["wire"] == 0 and entry["history"]["hits"] >= 1:
                entry["history_status"] = "PASS"
            else:
                entry["history_status"] = "MISS"
        if args.history_only:
            print(key, entry["history_status"], "history_ms=" + str(elapsed), flush=True)
            time.sleep(0.4)
            continue
        # Normal must precede fresh, which fills the original L1 cache.
        # Fresh comparison excludes forming bars and tolerates shifting window
        # edges, but reports differing closed values as failures.
        params = dict(symbol=symbol, period=period, session=session, adjust="none", count=args.count)
        cut = time.time()
        before = probe.health()
        normal, ms = probe.get("/v1/kline", params)
        middle = probe.health()
        fresh, fresh_ms = probe.get("/v1/kline", dict(params, fresh="1"))
        end = probe.health()
        a = canonical(normal.get("candles"), session)
        b = canonical(fresh.get("candles"), session)
        comparison = closed_overlap(a, b, period, cut)
        entry["latest"] = {"normal": summary(a), "fresh": summary(b), "normal_ms": ms,
                           "fresh_ms": fresh_ms, "normal_wire": delta(before, middle, "wire"),
                           "fresh_wire": delta(middle, end, "wire"),
                           "tail_merges": delta(before, middle, "tailMerges"),
                           "fresh_upstream": fresh.get("source") == "upstream" and fresh.get("fresh") is True,
                           **comparison}
        if not entry["latest"]["fresh_upstream"] or not entry["latest"]["fresh_wire"] or comparison["mismatches"]:
            entry["latest_status"] = "FAIL"
        elif comparison["compared"] < max(1, args.count - 2):
            entry["latest_status"] = "INCONCLUSIVE"
        else:
            entry["latest_status"] = "PASS"
        print(key, entry["history_status"], entry["latest_status"],
              "history_ms=" + str(elapsed), flush=True)
        time.sleep(0.4)
    evidence["final_health"] = probe.health()


def evidence_verdict(evidence):
    keys = ("history_status",) if evidence.get("scope") == "history-only" else ("history_status", "latest_status")
    flags = [e.get(k, "INCONCLUSIVE") for e in evidence["cases"] for k in keys]
    complete = [e.get("case") for e in evidence["cases"]] == ["/".join(x) for x in CASES]
    return ("FAIL" if evidence.get("error") or "FAIL" in flags else
            "PASS" if complete and len(flags) == len(CASES) * len(keys)
            and all(x == "PASS" for x in flags) else "INCONCLUSIVE")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=("cold", "warm"), required=True)
    parser.add_argument("--port", type=int, default=44131)
    parser.add_argument("--anchor", required=True, help="completed RTH date, YYYY-MM-DDT15:30:00 ET")
    parser.add_argument("--count", type=int, default=200)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--history-only", action="store_true",
                        help="separate historical persistence test; never queries latest candles")
    parser.add_argument("--confirm-dedicated", action="store_true")
    args = parser.parse_args()
    if not args.confirm_dedicated or not 1024 <= args.port <= 65535 or args.port == 44130:
        parser.error("dedicated test instance required; default production port forbidden")
    if not 21 <= args.count <= 1000:
        parser.error("count must be 21..1000")
    try:
        anchor = dt.datetime.strptime(args.anchor, "%Y-%m-%dT%H:%M:%S")
        if anchor.strftime("%H:%M:%S") != "15:30:00" or anchor.weekday() >= 5 or (
                dt.datetime.now(ET) - anchor.replace(tzinfo=ET)).total_seconds() < 8 * 3600:
            raise ValueError("choose a completed normal RTH trading day")
    except ValueError as e:
        parser.error(str(e))
    if args.output.exists():
        parser.error("refusing to overwrite existing evidence")
    baseline = {}
    if args.phase == "warm":
        if not args.baseline:
            parser.error("warm phase needs cold baseline JSON")
        old = json.loads(args.baseline.read_text(encoding="utf-8"))
        if old.get("phase") != "cold" or old.get("anchor") != args.anchor or old.get("count") != args.count or old.get("port") != args.port:
            parser.error("baseline parameters differ")
        scope = "history-only" if args.history_only else "history-and-latest"
        if old.get("scope", "history-and-latest") != scope:
            parser.error("baseline scope differs")
        baseline = {e["case"]: e for e in old.get("cases", [])}
        if set(baseline) != {"/".join(x) for x in CASES} or old.get("error") or evidence_verdict(old) != "PASS":
            parser.error("incomplete or non-passing baseline")
    token = os.environ.get("LB_HUB_API_TOKEN")
    if token is None:
        token = getpass.getpass("Dedicated Hub API token (empty if unprotected): ")
    evidence = {"schema": 1, "phase": args.phase, "port": args.port, "anchor": args.anchor,
                "scope": "history-only" if args.history_only else "history-and-latest",
                "count": args.count, "utc": dt.datetime.now(dt.timezone.utc).isoformat(), "cases": []}
    probe = Probe(args.port, token)
    try:
        run(args, probe, baseline, evidence)
    except (RuntimeError, ValueError, OSError, KeyError, TypeError) as e:
        # Use class only for unexpected exceptions to avoid accidental secrets.
        evidence["error"] = str(e) if isinstance(e, RuntimeError) else type(e).__name__
    finally:
        evidence["market_requests"] = probe.market_requests
        evidence["verdict"] = evidence_verdict(evidence)
        with args.output.open("x", encoding="utf-8") as f:
            json.dump(evidence, f, indent=2, allow_nan=False)
            f.write("\n")
    print("scope:", evidence["scope"], "verdict:", evidence["verdict"],
          "market requests:", probe.market_requests)
    return {"PASS": 0, "INCONCLUSIVE": 2, "FAIL": 1}[evidence["verdict"]]


if __name__ == "__main__":
    sys.exit(main())
