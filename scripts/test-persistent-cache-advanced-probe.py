import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("advanced", Path(__file__).with_name("persistent-cache-advanced-probe.py"))
a = importlib.util.module_from_spec(spec)
spec.loader.exec_module(a)


def fake_rows(at, n):
    return [dict(time=t, timestamp=a.dt.datetime.fromtimestamp(t, a.dt.timezone.utc).isoformat(),
                 session="Intraday", open=10, high=12, low=9, close=11, volume=100)
            for t in range(at - (n-1)*60, at+1, 60)]


class Fake:
    def __init__(self, bad=False):
        self.counters = {k: 0 for k in a.COUNTERS}
        self.counters.update(epoch=1, pageWrites=0, auditWrites=0)
        self.calls = {}
        self.n = 0
        self.bad = bad

    def health(self):
        return dict(self.counters)

    def get(self, path, params):
        assert path == "/v1/kline/history"
        self.n += 1
        key = (params["symbol"], params["session"])
        i = self.calls.get(key, 0)
        self.calls[key] = i + 1
        n = params["count"]
        assert n == [95, 100, 200, 200][i]
        at = int(a.dt.datetime.fromisoformat(params["datetime"]).replace(tzinfo=a.p.ET).timestamp())
        if i != 3:
            self.counters["history_wire"] += 1
        if i >= 2:
            self.counters["hits"] += 1
        if i == 2 and not self.bad:
            self.counters["gapFills"] += 1
        return {"candles": fake_rows(at, n)}, 1.0


class Tests(unittest.TestCase):
    def test_gap_and_full_fallback_negative_control(self):
        at = 1797366600
        rows = a.p.canonical(fake_rows(at, 200), "all")
        cases = {s+"/1m/"+m: a.p.summary(rows) for s,m in a.CASES}
        with patch.object(a.time, "sleep"):
            probe = Fake()
            out = {"cases": []}
            self.assertEqual(a.gap(probe, at, cases, out), "PASS")
            self.assertEqual(probe.n, 16)
            self.assertEqual(probe.counters["history_wire"], 12)
            self.assertEqual(probe.counters["gapFills"], 4)
            with self.assertRaisesRegex(RuntimeError, "incremental gap planner"):
                a.gap(Fake(bad=True), at, cases, {"cases": []})

    def test_latest_requires_merge_and_closed_match(self):
        at = 1797366600
        seed = a.p.canonical(fake_rows(at, 60), "all")
        rows = a.p.canonical(fake_rows(at, 40), "all")
        def obs(rs, merge=0, fresh=False):
            return rs, dict(a.p.summary(rs), wire=1, hits=merge, tailMerges=merge,
                            source="upstream", fresh=fresh)
        with patch.object(a.time, "time", return_value=at+10):
            for merge, verdict in [(1,"PASS"),(0,"INCONCLUSIVE")]:
                with patch.object(a, "observe", side_effect=[obs(seed),obs(rows,merge),obs(rows,fresh=True)]):
                    self.assertEqual(a.latest(None,{"cases":[]}, "SOXL.US","all"),verdict)
            changed = [dict(r) for r in rows]
            changed[0]["close"] = 12
            with patch.object(a, "observe", side_effect=[obs(seed),obs(rows,1),obs(changed,fresh=True)]):
                self.assertEqual(a.latest(None,{"cases":[]}, "SOXL.US","all"),"FAIL")

    def test_crash_cardinality_negative_control(self):
        before = dict(series_state=4, candle_bars=859)
        a.assert_same_storage_scope(before, dict(before))
        for after in (dict(series_state=8, candle_bars=1659),
                      dict(series_state=4, candle_bars=860),
                      dict(series_state=5, candle_bars=859)):
            with self.assertRaisesRegex(RuntimeError, "scope reuse not established"):
                a.assert_same_storage_scope(before, after)

    def test_history_rejects_gap(self):
        rows = a.p.canonical(fake_rows(180,3),"all")
        rows[1]["time"] += 1
        with patch.object(a,"observe",return_value=(rows,{})):
            with self.assertRaisesRegex(RuntimeError,"non-dense"):
                a.history(None,"SOXL.US","all",180,3)


if __name__ == "__main__":
    unittest.main()
