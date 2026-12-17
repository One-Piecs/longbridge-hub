#!/usr/bin/env python3
"""Observe an unmodified OpenBar via dedicated Hub /health only. No market calls."""
import argparse
import datetime as dt
import getpass
import json
import os
from pathlib import Path
import sys
import time
import urllib.request

CLASSES=("normalLatest","freshLatest","legacyHistory","strictHistory")
REQUEST=("requests","requestedRows","returnedRows","errors","coalesced",
         "countLE20","count21To200","count201To999","count1000","durationUsTotal",
         "errorCanceled","errorDeadline","errorScope","errorInvalidVendor","errorQuota","errorQueue","errorOther")
WIRE=("wireTokensConsumed","historyWireTokensUsed","controlWireTokensUsed","totalRateLimited")
CACHE=("hits","misses","tailMerges","gapFills","pageHits","pageWrites","auditWrites",
       "freshWrites","freshRows","freshWriteSkipped","freshWriteDropped","freshWriteErrors",
       "freshWriteTimeouts","windowMerges","windowReusedRows","windowTailRows",
       "windowFallbacks","windowRenewals","errors","dirtyOverflow","epochInvalidations")
SUB=("candleAuditAttempts","candleAuditFailures","candleAuditMismatches",
     "transportEpochGapCount","bootstrapUncertainCount","clientsRegistered","clientsRemoved",
     "peakClients","candleSubscribeDecisions","candleSeedDecisions","candleReuseDecisions")
STAGES=("idle","startup","symbol-switch","period-switch","history-scroll","background-resume","mixed")

def integer(obj,key,optional=False):
    v=obj.get(key,0 if optional else None)
    if type(v) is not int or v<0:
        raise ValueError("invalid or missing metric: "+key)
    return v

DIAG=("live","ttl","freshDispatch","freshWiderJoined","freshWiderReused","freshWiderFallbacks","normalDispatch","l2Admitted","l2AdmittedFull",
      "windowMerge","denseMerge","historyDense","historyPage","legacyDirect")
BYPASS=("disabled","store","integrity","period","adjust","market","meta","recovery","epoch","entitlement","count","reservation")
TASKS=("normalTask","freshTask","historyTask","historyGapTask")
WIDER=("scopeUnknown","adjust","market","period","session","count","canceled",
       "exactPending","noCandidate","sealed","attached")
def diagnostic(data):
    d=data["candleDiagnostics"]
    out={k:integer(d,k) for k in DIAG}
    # v2 remains readable for older binaries; missing counters are not zero.
    if "freshWiderDecisions" in d:
        for k in WIDER:
            out["wider."+k]=integer(d["freshWiderDecisions"],k)
    for k in BYPASS:
        out["bypass."+k]=integer(d["l2Bypass"],k)
    for k in TASKS:
        t=d[k]
        for m in ("scheduled","completed","errors","returnedRows"):
            out[k+"."+m]=integer(t,m)
        for phase in ("queue","execution"):
            for m in ("calls","totalUs"):
                out[k+"."+phase+"."+m]=integer(t[phase],m)
    for k in ("reservation","fullAdmission"):
        for m in ("calls","totalUs"):
            out[k+"."+m]=integer(d[k],m)
    return out

def native_diagnostic(data):
    d=data["nativeCandleDiagnostics"]
    out={k:integer(d,k) for k in ("seedRuns","seedRequestedRows","seedReturnedRows","seedErrors","seedCount1000")}
    for k in ("latest","history"):
        v=d[k]
        for m in ("tokenErrors","sdkAttempts","sdkErrors","panics"):
            out[k+"."+m]=integer(v,m)
        for phase in ("tokenWait","sdk"):
            for m in ("calls","totalUs"):
                out[k+"."+phase+"."+m]=integer(v[phase],m)
    for m in ("calls","totalUs"):
        out["seedPull."+m]=integer(d["seedPull"],m)
    return out

def project(data,enabled):
    up=data["upstream"]
    if data.get("status")!="ok" or up.get("status")!="connected" or not up.get("ready"):
        raise ValueError("upstream not ready")
    p=data.get("persistence")
    if enabled and (not p or not p.get("ready") or p.get("unsafe")):
        raise ValueError("enabled persistence not ready")
    if not enabled and p is not None:
        raise ValueError("persistence expected disabled")
    req=data["candleRequests"]
    limiter=data["rateLimiter"]
    sub=data["subscriptions"]
    return {
        "uptime":integer(data,"uptimeSec"),"epoch":integer(up,"epoch",True),
        "requests":{k:{m:integer(req[k],m) for m in REQUEST} for k in CLASSES},
        "wire":{m:integer(limiter,m) for m in WIRE},
        "diagnostics":diagnostic(data),
        "native":native_diagnostic(data),
        "cache":{m:integer(p,m) for m in CACHE} if enabled else {},
        "subscriptions":{m:integer(sub,m,True) for m in SUB},
        "clients":integer(sub,"connectedClients"),
        "dirtyPending":integer(p,"dirtyPending") if enabled else 0,
        "freshWritePending":integer(p,"freshWritePending") if enabled else 0,
        "historyGuard":bool(data.get("historyGuard",{}).get("active")),
        "backoff":integer(limiter,"backoffUntil",True)>int(time.time()*1000),
        "inFlight":integer(limiter,"inFlight"),
    }

def differences(a,b):
    if a["epoch"]!=b["epoch"] or b["uptime"]<a["uptime"]:
        raise ValueError("epoch changed or process restarted")
    def subtract(x,y):
        if x.keys()!=y.keys():
            raise ValueError("metric set changed")
        out={k:y[k]-v for k,v in x.items()}
        if any(v<0 for v in out.values()):
            raise ValueError("counter reset")
        return out
    out={k:subtract(a[k],b[k]) for k in ("wire","cache","subscriptions","diagnostics","native")}
    out["requests"]={k:subtract(a["requests"][k],b["requests"][k]) for k in CLASSES}
    for v in out["requests"].values():
        if sum(v[m] for m in ("countLE20","count21To200","count201To999","count1000"))!=v["requests"]:
            raise ValueError("request snapshot raced completion; repeat stage")
        if v["errors"]>v["requests"] or v["coalesced"]>v["requests"]:
            raise ValueError("request snapshot inconsistent")
        v["meanGatewayMs"]=round(v["durationUsTotal"]/v["requests"]/1000,3) if v["requests"] else None
    return out

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None

def read_health(opener,url,token,enabled):
    req=urllib.request.Request(url,headers={"Authorization":"Bearer "+token} if token else {})
    with opener.open(req,timeout=10) as resp:
        raw=resp.read(2*1024*1024+1)
    if len(raw)>2*1024*1024:
        raise ValueError("oversize health")
    return project(json.loads(raw),enabled)

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--confirm-dedicated",action="store_true")
    ap.add_argument("--confirm-single-app",action="store_true",
                    help="operator confirms only one OpenBar process; multiple WS connections may belong to it")
    ap.add_argument("--port",type=int,default=44131)
    ap.add_argument("--cache",choices=("on","off"),required=True)
    ap.add_argument("--stage",choices=STAGES,required=True)
    ap.add_argument("--seconds",type=int,default=60)
    ap.add_argument("--output",type=Path,required=True)
    args=ap.parse_args()
    if not args.confirm_dedicated or not 1024<=args.port<=65535 or args.port==44130:
        ap.error("dedicated nonproduction loopback port required")
    if not 10<=args.seconds<=180:
        ap.error("seconds must be 10..180")
    if args.output.exists():
        ap.error("output exists; choose a new file")
    token=os.environ.get("LB_HUB_API_TOKEN")
    if token is None:
        token=getpass.getpass("Dedicated Hub token (empty if none): ")
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
    url="http://127.0.0.1:"+str(args.port)+"/health"
    result={"schema":"openbar-demand/v2","cache":args.cache,"stage":args.stage,
            "seconds":args.seconds,"started":dt.datetime.now(dt.timezone.utc).isoformat(),
            "status":"INCONCLUSIVE","singleAppOperatorConfirmed":args.confirm_single_app,"samples":[]}
    try:
        before=read_health(opener,url,token,args.cache=="on")
        if before["clients"]>1 and not args.confirm_single_app:
            raise ValueError("more than one streaming client at start")
        result["samples"].append(before)
        print("START "+args.stage+"; perform only the selected OpenBar actions.",flush=True)
        start=time.monotonic()
        # At most 13 health reads at 15-second spacing plus final read.
        # Meta may refresh upstream entitlement data: not a zero-wire tool.
        for elapsed in range(15,args.seconds,15):
            time.sleep(max(0,start+elapsed-time.monotonic()))
            result["samples"].append(read_health(opener,url,token,args.cache=="on"))
        time.sleep(max(0,start+args.seconds-time.monotonic()))
        result["samples"].append(read_health(opener,url,token,args.cache=="on"))
        samples=result["samples"]
        for a,b in zip(samples,samples[1:]):
            differences(a,b)
        result["delta"]=differences(samples[0],samples[-1])
        reasons=[]
        if max(s["clients"] for s in samples)>1 and not args.confirm_single_app: reasons.append("multiple connections; application count unverified")
        if any(s["historyGuard"] or s["backoff"] for s in samples): reasons.append("quota/backoff")
        if any(s["epoch"]!=samples[0]["epoch"] for s in samples): reasons.append("epoch change")
        if samples[-1]["dirtyPending"] or samples[-1]["freshWritePending"]: reasons.append("pending persistence")
        if samples[0]["inFlight"] or samples[-1]["inFlight"]: reasons.append("in-flight boundary")
        if args.stage!="idle" and not sum(v["requests"] for v in result["delta"]["requests"].values()):
            reasons.append("no completed candle HTTP requests")
        result["reasons"]=reasons
        result["status"]="INCONCLUSIVE" if reasons else "OBSERVED"
    except (ValueError,KeyError,TypeError,RuntimeError,OSError) as exc:
        # Never emit response bodies, account details, URLs or tokens.
        result["failure"]=type(exc).__name__
        if isinstance(exc,ValueError) and str(exc) in ("epoch changed or process restarted","counter reset","request snapshot raced completion; repeat stage","request snapshot inconsistent","metric set changed"):
            result["reason"]=str(exc)
    fd=os.open(args.output,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"w",encoding="utf-8") as out:
        json.dump(result,out,indent=2,allow_nan=False)
        out.write("\n")
    print(result["status"],args.output)
    if "delta" in result:
        for k,v in result["delta"]["requests"].items():
            print(k,"calls",v["requests"],"1000-row",v["count1000"],"mean_ms",v["meanGatewayMs"])
    return 0 if result["status"]=="OBSERVED" else 2

if __name__=="__main__":
    sys.exit(main())
