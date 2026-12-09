#!/usr/bin/env python3
"""Offline Linux-compatible mock tests; not a native launchd test."""
import hashlib,importlib.util,json,os,plistlib,subprocess,tempfile,unittest
from pathlib import Path
from unittest.mock import patch

def load(name):
    path=Path(__file__).with_name(name+".py")
    spec=importlib.util.spec_from_file_location(name,path)
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
    return mod

manager=load("manage-service")
verifier=load("verify-prebuilt")

class Mock(manager.Service):
    def __init__(self,home):
        super().__init__(home)
        self.running=False
        self.registered=False
        self.v2=False
        self.authorized=False
        self.fail_auth=False
        self.calls=[]
    def ctl(self,*args):
        self.calls.append(args)
        rc=0;out="";err=""
        if args==("print",self.domain): pass
        elif args==("print",self.service):
            if self.registered:out="path = "+str(self.plist)
            else:rc=113
        elif args==("print",self.domain+"/com.onepiecs.longbridge-hub"):rc=0 if self.v2 else 113
        elif args[0]=="bootstrap":
            self.registered=True;self.running=self.spec["RunAtLoad"]
        elif args[0]=="kickstart":self.running=True
        elif args[0]=="bootout":self.registered=False;self.running=False
        else:raise AssertionError(args)
        return subprocess.CompletedProcess(args,rc,out,err)
    def cli(self,op,capture=False):
        self.calls.append((op,))
        rc=0;out=""
        if op=="quiescent":rc=int(self.running)
        elif op in ("doctor","permissions"):pass
        elif op=="auth":
            rc=int(self.fail_auth)
            if not rc:self.authorized=True
        elif op=="status":
            rc=0 if self.running and self.authorized else 2 if self.running else 1
            out=json.dumps({"process_liveness":self.running,"authenticated_status":"ok" if self.authorized else "auth_required"})
        else:raise AssertionError(op)
        return subprocess.CompletedProcess([op],rc,out,"")

class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home=Path(self.tmp.name)
        self.app=self.home/"Library/Application Support/longbridge-hub-v3"
        self.data=self.home/".longbridge-hub-v3"
        self.plist=self.home/"Library/LaunchAgents/com.one-piecs.longbridge-hub-v3.plist"
        self.app.mkdir(parents=True,mode=0o700);self.data.mkdir(mode=0o700);self.plist.parent.mkdir()
        self.app.chmod(0o700)
        self.bin=self.app/"longbridge-hub-v3";self.bin.write_text("fixture");self.bin.chmod(0o700)
        self.cfg=self.app/"hub.env";self.cfg.write_text("LB_HUB_DATA="+str(self.data)+"\n");self.cfg.chmod(0o600)
        self.spec={"Label":"com.one-piecs.longbridge-hub-v3","ProgramArguments":[str(self.bin),"serve-config",str(self.cfg)],"WorkingDirectory":str(self.app),"RunAtLoad":False,"KeepAlive":False,"Umask":0o77,"StandardOutPath":str(self.app/"stdout.log"),"StandardErrorPath":str(self.app/"stderr.log")}
        self.plist.write_bytes(plistlib.dumps(self.spec));self.plist.chmod(0o600)
    def test_lifecycle(self):
        m=Mock(self.home)
        m.v2=True
        with self.assertRaises(ValueError):m.execute("start")
        m.v2=False
        m.execute("start");self.assertTrue(m.running)
        m.execute("enable");self.assertTrue(plistlib.loads(self.plist.read_bytes())["RunAtLoad"])
        m.fail_auth=True
        with self.assertRaises(ValueError):m.execute("auth")
        self.assertFalse(m.running)
        m.fail_auth=False
        m.execute("auth");self.assertTrue(m.running and m.authorized)
        m.execute("restart");self.assertTrue(m.running)
        m.execute("disable");self.assertFalse(plistlib.loads(self.plist.read_bytes())["RunAtLoad"])
        m.execute("uninstall");self.assertFalse(m.running or self.plist.exists())
        self.assertTrue(self.cfg.exists() and self.data.exists() and self.bin.exists() and self.plist.with_suffix(".plist.retired").exists())
    def test_custom_and_login_refusal(self):
        m=Mock(self.home)
        v2=self.plist.parent/"com.onepiecs.longbridge-hub.plist";v2.touch()
        with self.assertRaises(ValueError):m.execute("enable")
        v2.unlink()
        self.spec["ProgramArguments"]=["/untrusted"];self.plist.write_bytes(plistlib.dumps(self.spec))
        with self.assertRaises(ValueError):m.execute("stop")
    def test_prebuilt(self):
        candidate=self.home/"candidate"
        info={"module":"github.com/One-Piecs/longbridge-hub/v3/live","goos":"darwin","goarch":"arm64","cgo":"0","schema":6,"factor_schema":1}
        candidate.write_text("#!/bin/sh\n[ \"$1\" = version ] || exit 1\nprintf '%s\\n' '"+json.dumps(info)+"'\n")
        digest=hashlib.sha256(candidate.read_bytes()).hexdigest()
        dst=self.home/"verified"
        verifier.verify(candidate,digest,dst)
        self.assertEqual(dst.read_bytes(),candidate.read_bytes())
        with self.assertRaises(ValueError):verifier.verify(candidate,"0"*64,self.home/"wrong")
        info["goarch"]="amd64"
        candidate.write_text("#!/bin/sh\nprintf '%s\\n' '"+json.dumps(info)+"'\n")
        with self.assertRaises(ValueError):verifier.verify(candidate,hashlib.sha256(candidate.read_bytes()).hexdigest(),self.home/"wrongarch")

if __name__=="__main__":unittest.main()
