#!/usr/bin/env python3
"""Local-only redacted v3 entitlement drift diagnosis; no candle requests."""
import argparse
import datetime as dt
import getpass
import hashlib
import hmac
import importlib.util
import json
import os
import re
from pathlib import Path
import secrets
import sqlite3
import sys

_spec = importlib.util.spec_from_file_location("cache_probe", Path(__file__).with_name("persistent-cache-probe.py"))
p = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p)
REGIONS = ("", "global", "cn")


def require(ok, msg):
    if not ok:
        raise RuntimeError(msg)


def go_json(value):
    # Match encoding/json string escaping for the v2 []any identity.
    return (json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            .replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
            .replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")).encode("utf-8")


def profile(meta, now):
    require(meta.get("ready") is True and meta.get("status") == "connected"
            and type(meta.get("memberId")) is int and meta["memberId"] > 0
            and isinstance(meta.get("quoteLevel"), str) and meta["quoteLevel"],
            "unidentified or disconnected profile")
    packages = meta.get("packages") or []
    require(isinstance(packages, list), "invalid package list")
    keys = []
    for pkg in packages:
        key = pkg.get("key")
        require(isinstance(key, str) and key.strip(), "empty package key")
        dates = []
        for field in ("startAt", "endAt"):
            val = pkg.get(field)
            if val:
                stamp = dt.datetime.fromisoformat(val.replace("Z", "+00:00"))
                require(stamp.tzinfo is not None, "package time lacks timezone")
                dates.append(stamp)
            else:
                dates.append(None)
        start, end = dates
        require((start is None or start <= now) and (end is None or end > now)
                and (start is None or end is None or start < end),
                "package not currently valid")
        keys.append(key)
    return {"memberId": meta["memberId"], "quoteLevel": meta["quoteLevel"],
            "packageKeys": sorted(set(keys)), "authMode": meta.get("authMode")}


def canonical_quote_level(raw):
    entries = raw.split(";")
    seen = set()
    for entry in entries:
        key, sep, body = entry.partition(":")
        fields = body.split("|")
        if (not sep or not re.fullmatch(r"[A-Z0-9]{4}", key) or key in seen
                or len(fields) != 4 or fields[0] != "OpenAPI" or fields[1] != key
                or fields[2] not in ("Global", "Mainland")
                or not re.fullmatch(r"(?:NBBO|Delay|LV[0-9]+)", fields[3])):
            return raw
        seen.add(key)
    return ";".join(sorted(entries))


def namespace(identity, region, period):
    semantic = "longbridge-ws/raw-us-1m/v1" if period == "1m" else "longbridge-ws/raw-us-native/v1"
    return hashlib.sha256(go_json(["entitlement-keyset/v3", semantic, region,
                                   identity["memberId"], canonical_quote_level(identity["quoteLevel"]),
                                   identity["packageKeys"]])).hexdigest()


def fingerprints(identity, secret):
    values = dict(identity, canonicalQuoteLevel=canonical_quote_level(identity["quoteLevel"]))
    return {k: hmac.new(secret, go_json([k, v]), hashlib.sha256).hexdigest()
            for k, v in values.items()}


def db_summary(path, identity):
    path = path.resolve(strict=True)
    require(path.name == "market-advanced-test.db", "only isolated advanced test DB permitted")
    con = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=3)
    try:
        con.execute("BEGIN")
        rows = con.execute("""SELECT symbol,period,session_mode,adjust_mode,namespace,COUNT(*)
                              FROM candle_bars GROUP BY symbol,period,session_mode,adjust_mode,namespace""").fetchall()
        scopes = {}
        for sym, period, session, adjust, ns, count in rows:
            key = "/".join((sym, period, session, adjust))
            item = scopes.setdefault(key, {"namespaces": 0, "bars": 0,
                                           "current_matches": {r or "(default)": 0 for r in REGIONS}})
            item["namespaces"] += 1
            item["bars"] += count
            for r in REGIONS:
                if hmac.compare_digest(ns, namespace(identity, r, period)):
                    item["current_matches"][r or "(default)"] += 1
        con.rollback()
        return scopes
    finally:
        con.close()


def compare(before, after):
    return {k + "_changed": before[k] != after[k] for k in
            ("memberId", "quoteLevel", "canonicalQuoteLevel", "packageKeys", "authMode")}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--phase", choices=("before", "after"), required=True)
    ap.add_argument("--confirm-dedicated", action="store_true")
    ap.add_argument("--db", type=Path, default=Path("market-advanced-test.db"))
    ap.add_argument("--state", type=Path, default=Path(".scope-v3-local.json"))
    args = ap.parse_args()
    if not args.confirm_dedicated:
        ap.error("dedicated 127.0.0.1:44131 required")
    if args.phase == "before" and args.state.exists():
        ap.error("refusing to overwrite local state; choose a new --state")
    token = os.environ.get("LB_HUB_API_TOKEN")
    if token is None:
        token = getpass.getpass("Dedicated Hub API token (empty if unprotected): ")
    probe = p.Probe(44131, token)
    try:
        health = probe.health()
        meta, _ = probe.get("/v1/meta")
        after_health = probe.health()
        require(p.delta(health, after_health, "history_wire") == 0, "unexpected history call")
        identity = profile(meta, dt.datetime.now(dt.timezone.utc))
        if args.phase == "before":
            secret = secrets.token_bytes(32)
            old = None
        else:
            require(not args.state.is_symlink() and args.state.is_file(), "missing local state")
            if os.name != "nt":
                require(args.state.stat().st_mode & 0o077 == 0, "local state must be private")
            old = json.loads(args.state.read_text(encoding="utf-8"))
            require(old.get("schema") == 2, "v3 local state required")
            secret = bytes.fromhex(old["local_secret"])
            require(len(secret) == 32, "invalid local state secret")
        fp = fingerprints(identity, secret)
        groups = db_summary(args.db, identity)
        report = {"phase": args.phase, "epoch": after_health["epoch"], "uptime": after_health["uptime"],
                  "history_requests": 0, "series": groups}
        if old is not None:
            report["changed"] = compare(old["fingerprints"], fp)
            report["before_series"] = old["series"]
        else:
            state = {"schema": 2, "local_secret": secret.hex(), "fingerprints": fp, "series": groups}
            fd = os.open(args.state, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(state, f, indent=2)
                f.write("\n")
        print(json.dumps(report, indent=2))
        return 0
    except (RuntimeError, OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error) as e:
        # No raw profile, namespace, secret, exception body or account data.
        print("diagnostic failed:", str(e) if type(e) is RuntimeError else type(e).__name__, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
