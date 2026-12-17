import datetime as dt
import importlib.util
from pathlib import Path
import sqlite3
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("scope", Path(__file__).with_name("persistent-scope-probe.py"))
s = importlib.util.module_from_spec(spec)
spec.loader.exec_module(s)


class Tests(unittest.TestCase):
    def setUp(self):
        self.now = dt.datetime(2026, 12, 17, tzinfo=dt.timezone.utc)
        self.meta = dict(ready=True, status="connected", memberId=7, quoteLevel="test",
                         authMode="oauth", packages=[dict(key="B", name="display"), dict(key="A")])

    def test_identity(self):
        before = s.profile(self.meta, self.now)
        self.meta["packages"].reverse()
        self.meta["packages"][0]["name"] = "translated"
        self.meta["packages"].append(dict(key="A"))
        after = s.profile(self.meta, self.now)
        self.assertEqual(before, after)
        secret = b"x" * 32
        self.assertFalse(any(s.compare(s.fingerprints(before, secret), s.fingerprints(after, secret)).values()))
        self.meta["quoteLevel"] = "changed"
        after = s.profile(self.meta, self.now)
        self.assertTrue(s.compare(s.fingerprints(before, secret), s.fingerprints(after, secret))["quoteLevel_changed"])
        self.assertNotEqual(s.namespace(before, "", "1m"), s.namespace(after, "", "1m"))

    def test_db_matches_current_scope_without_exporting_namespace(self):
        i = s.profile(self.meta, self.now)
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "market-advanced-test.db"
            c = sqlite3.connect(db)
            c.execute("CREATE TABLE candle_bars(symbol,period,session_mode,adjust_mode,namespace)")
            ns = s.namespace(i, "global", "1m")
            c.executemany("INSERT INTO candle_bars VALUES(?,?,?,?,?)", [
                ("SOXL.US","1m","all","none",ns), ("SOXL.US","1m","all","none","old")])
            c.commit()
            c.close()
            got = s.db_summary(db, i)
            self.assertEqual(got["SOXL.US/1m/all/none"]["namespaces"], 2)
            self.assertEqual(got["SOXL.US/1m/all/none"]["current_matches"]["global"], 1)
            self.assertNotIn(ns, str(got))

    def test_quote_level_permutation_and_permission_change(self):
        left = "T001:OpenAPI|T001|Global|NBBO"
        right = "T002:OpenAPI|T002|Mainland|LV1"
        self.meta["quoteLevel"] = right + ";" + left
        before = s.profile(self.meta, self.now)
        self.meta["quoteLevel"] = left + ";" + right
        after = s.profile(self.meta, self.now)
        self.assertEqual(s.namespace(before, "", "1m"), s.namespace(after, "", "1m"))
        secret = b"x" * 32
        changes = s.compare(s.fingerprints(before, secret), s.fingerprints(after, secret))
        self.assertTrue(changes["quoteLevel_changed"])
        self.assertFalse(changes["canonicalQuoteLevel_changed"])
        after["quoteLevel"] = after["quoteLevel"].replace("NBBO", "Delay")
        self.assertNotEqual(s.namespace(before, "", "1m"), s.namespace(after, "", "1m"))
        opaque = right + ";" + left + ";" + right
        self.assertEqual(s.canonical_quote_level(opaque), opaque)

    def test_expired_package_rejected(self):
        self.meta["packages"][0]["endAt"] = self.now.isoformat()
        with self.assertRaises(RuntimeError):
            s.profile(self.meta, self.now)


if __name__ == "__main__":
    unittest.main()
