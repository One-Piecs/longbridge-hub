import importlib.util
from pathlib import Path
import unittest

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

    def test_epoch_fence(self):
        with self.assertRaises(RuntimeError):
            p.delta({"epoch": 1, "wire": 0}, {"epoch": 2, "wire": 1}, "wire")


if __name__ == "__main__":
    unittest.main()
