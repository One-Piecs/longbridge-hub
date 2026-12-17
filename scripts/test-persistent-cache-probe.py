import importlib.util
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("probe", Path(__file__).with_name("persistent-cache-probe.py"))
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)


def row(ts, session="Intraday"):
    return dict(time=ts, timestamp=p.dt.datetime.fromtimestamp(ts, p.dt.timezone.utc).isoformat(),
                session=session, open=10, high=12, low=9, close=11, volume=100)


class ProbeTests(unittest.TestCase):
    def test_order_and_session(self):
        for rows, mode in [([row(60), row(60)], "all"), ([row(60, "Pre")], "intraday")]:
            with self.assertRaises(ValueError):
                p.canonical(rows, mode)

    def test_closed_overlap(self):
        a = p.canonical([row(60), row(120), row(180)], "all")
        b = p.canonical([row(120), row(180), row(240)], "all")
        b[1]["close"] = 12
        self.assertEqual(p.closed_overlap(a, b, "1m", 240)["mismatches"], 0)
        self.assertEqual(p.closed_overlap(a, b, "1m", 300)["mismatches"], 1)

    def test_hash_covers_turnover(self):
        a = p.canonical([row(60)], "all")
        b = p.canonical([dict(row(60), turnover=100)], "all")
        self.assertNotEqual(p.digest(a), p.digest(b))

    def test_history_only_scope_and_request_budget(self):
        class Fake:
            def __init__(self, warm=False):
                self.warm = warm
                self.requests = []
            def health(self):
                return dict(epoch=1, history_wire=0 if self.warm else len(self.requests),
                            hits=len(self.requests) if self.warm else 0,
                            pageWrites=0, auditWrites=0)
            def get(self, path, params):
                if path != "/v1/kline/history":
                    raise AssertionError("latest path entered in history-only mode")
                self.requests.append(path)
                anchor = int(p.dt.datetime.fromisoformat(params["datetime"]).replace(tzinfo=p.ET).timestamp())
                step = int(params["period"][:-1]) * 60
                return {"candles": [row(anchor - step * (params["count"] - 1 - i))
                                    for i in range(params["count"])]}, 1.0

        args = SimpleNamespace(phase="cold", history_only=True, anchor="2026-12-15T15:30:00", count=21)
        cold = {"scope": "history-only", "cases": []}
        warm = {"scope": "history-only", "cases": []}
        with patch.object(p.time, "sleep"):
            first = Fake()
            p.run(args, first, {}, cold)
            self.assertEqual(len(first.requests), 8)
            self.assertEqual(p.evidence_verdict(cold), "PASS")
            args.phase = "warm"
            second = Fake(warm=True)
            p.run(args, second, {e["case"]: e for e in cold["cases"]}, warm)
            self.assertEqual(len(second.requests), 8)
            self.assertEqual(p.evidence_verdict(warm), "PASS")
            self.assertTrue(all(e["history"]["wire"] == 0 for e in warm["cases"]))
            self.assertTrue(all("latest_status" not in e for e in warm["cases"]))
        self.assertEqual(p.evidence_verdict(dict(warm, scope="history-and-latest")), "INCONCLUSIVE")
        self.assertEqual(p.evidence_verdict(dict(warm, cases=warm["cases"][:-1])), "INCONCLUSIVE")
        self.assertEqual(p.evidence_verdict(dict(warm, error="failed")), "FAIL")
        warm["cases"][0]["history_status"] = "MISS"
        self.assertEqual(p.evidence_verdict(warm), "INCONCLUSIVE")

    def test_epoch_fence(self):
        with self.assertRaises(RuntimeError):
            p.delta({"epoch": 1, "wire": 0}, {"epoch": 2, "wire": 1}, "wire")


if __name__ == "__main__":
    unittest.main()
