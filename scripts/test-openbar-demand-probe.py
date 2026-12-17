#!/usr/bin/env python3
import importlib.util
from pathlib import Path
import unittest
import copy

spec=importlib.util.spec_from_file_location("demand",Path(__file__).with_name("openbar-demand-probe.py"))
m=importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class ProbeTest(unittest.TestCase):
    def fixture(self):
        return {"status":"ok","uptimeSec":10,"upstream":{"ready":True,"status":"connected","epoch":1,"memberId":1234,"secret":"never"},
                "rateLimiter":dict({k:0 for k in m.WIRE},inFlight=0,backoffUntil=0),
                "subscriptions":{"connectedClients":1},
                "nativeCandleDiagnostics":dict({k:0 for k in ("seedRuns","seedRequestedRows","seedReturnedRows","seedErrors","seedCount1000")},
                    seedPull={"calls":0,"totalUs":0},
                    **{k:dict({m:0 for m in ("tokenErrors","sdkAttempts","sdkErrors","panics")},tokenWait={"calls":0,"totalUs":0},sdk={"calls":0,"totalUs":0}) for k in ("latest","history")}),
                "candleDiagnostics":dict({k:0 for k in m.DIAG},
                    l2Bypass={k:0 for k in m.BYPASS},
                    reservation={"calls":0,"totalUs":0},fullAdmission={"calls":0,"totalUs":0},
                    **{k:{"scheduled":0,"completed":0,"errors":0,"returnedRows":0,
                         "queue":{"calls":0,"totalUs":0},"execution":{"calls":0,"totalUs":0}} for k in m.TASKS}),
                "candleRequests":{k:{v:0 for v in m.REQUEST} for k in m.CLASSES},
                "persistence":dict({k:0 for k in m.CACHE},ready=True,unsafe=False,dirtyPending=0,freshWritePending=0)}

    def test_redacted_delta(self):
        data=self.fixture()
        a=m.project(data,True)
        self.assertNotIn("1234",str(a))
        self.assertNotIn("never",str(a))
        data["uptimeSec"]=20
        v=data["candleRequests"]["freshLatest"]
        v.update(requests=2,count1000=2,requestedRows=2000,returnedRows=2000,durationUsTotal=400000)
        b=m.project(data,True)
        delta=m.differences(a,b)
        self.assertEqual(delta["requests"]["freshLatest"]["meanGatewayMs"],200)
        self.assertEqual(delta["requests"]["freshLatest"]["count1000"],2)
        self.assertIsNone(delta["requests"]["normalLatest"]["meanGatewayMs"])

    def test_reset_and_epoch(self):
        a=m.project(self.fixture(),True)
        for key in ("epoch","uptime"):
            b=copy.deepcopy(a)
            b[key]=0
            with self.assertRaises(ValueError): m.differences(a,b)
        b=copy.deepcopy(a)
        a["wire"]["wireTokensConsumed"]=1
        with self.assertRaises(ValueError): m.differences(a,b)

    def test_no_fake_missing_metrics(self):
        data=self.fixture()
        del data["candleRequests"]["freshLatest"]["requests"]
        with self.assertRaises(ValueError): m.project(data,True)
        data=self.fixture()
        with self.assertRaises(ValueError): m.project(data,False)
        del data["persistence"]
        self.assertEqual(m.project(data,False)["cache"],{})

    def test_wider_decisions_are_optional_but_not_invented(self):
        data=self.fixture()
        old=m.project(data,True)
        self.assertNotIn("wider.attached",old["diagnostics"])
        data["candleDiagnostics"]["freshWiderDecisions"]={k:0 for k in m.WIDER}
        before=m.project(data,True)
        with self.assertRaises(ValueError): m.differences(old,before)
        data["candleDiagnostics"]["freshWiderDecisions"]["noCandidate"]=3
        after=m.project(data,True)
        self.assertEqual(m.differences(before,after)["diagnostics"]["wider.noCandidate"],3)
        del data["candleDiagnostics"]["freshWiderDecisions"]["sealed"]
        with self.assertRaises(ValueError): m.project(data,True)

    def test_raced_snapshot(self):
        a=m.project(self.fixture(),True)
        b=copy.deepcopy(a)
        b["requests"]["normalLatest"]["countLE20"]=1
        with self.assertRaises(ValueError): m.differences(a,b)

if __name__=="__main__":
    unittest.main()
