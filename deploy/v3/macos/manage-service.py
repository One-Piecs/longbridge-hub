#!/usr/bin/env python3
"""Manage only the exact installer-owned V3 LaunchAgent in a GUI user domain."""
import fcntl,json,os,plistlib,stat,subprocess,sys,tempfile,time
from pathlib import Path

def require(ok,msg):
    if not ok: raise ValueError(msg)

def private(p,mode,dir=False):
    st=p.lstat()
    require(st.st_uid==os.getuid() and stat.S_IMODE(st.st_mode)==mode and
            (stat.S_ISDIR(st.st_mode) if dir else stat.S_ISREG(st.st_mode) and st.st_nlink==1),"invalid private installed path")

class Service:
    def __init__(self,home):
        self.home=home
        self.app=home/"Library/Application Support/longbridge-hub-v3"
        self.data=home/".longbridge-hub-v3"
        self.plist=home/"Library/LaunchAgents/com.one-piecs.longbridge-hub-v3.plist"
        self.bin=self.app/"longbridge-hub-v3"
        self.cfg=self.app/"hub.env"
        self.domain=f"gui/{os.getuid()}"
        self.label="com.one-piecs.longbridge-hub-v3"
        self.service=f"{self.domain}/{self.label}"
        for p in (home/"Library",self.app.parent,self.plist.parent):
            require(not p.is_symlink(),"symlinked install parent")
        for p in (self.app,self.data): private(p,0o700,True)
        for p,m in ((self.bin,0o700),(self.cfg,0o600),(self.plist,0o600)): private(p,m)
        self.guard=self.app/"service-operation.lock"
    def validate(self):
        self.spec=plistlib.loads(self.plist.read_bytes())
        expected={"Label":self.label,"ProgramArguments":[str(self.bin),"serve-config",str(self.cfg)],
                  "WorkingDirectory":str(self.app),"RunAtLoad":self.spec.get("RunAtLoad"),"KeepAlive":False,
                  "Umask":0o77,"StandardOutPath":str(self.app/"stdout.log"),"StandardErrorPath":str(self.app/"stderr.log")}
        require(type(self.spec.get("RunAtLoad")) is bool and self.spec==expected,"custom LaunchAgent refused")
        paths=[v.split("=",1)[1] for v in self.cfg.read_text().splitlines() if v.startswith("LB_HUB_DATA=")]
        require(paths==[str(self.data)],"installed data path override refused")
        for p in (self.app/"stdout.log",self.app/"stderr.log"):
            if os.path.lexists(p): private(p,0o600)
    def ctl(self,*args):
        return subprocess.run(["launchctl",*args],capture_output=True,text=True,timeout=30)
    def domain_ok(self):
        require(self.ctl("print",self.domain).returncode==0,"GUI launchd domain unavailable")
    def loaded(self,name):
        p=self.ctl("print",name)
        if p.returncode==0:
            if name==self.service:
                require(any(line.strip()=="path = "+str(self.plist) for line in p.stdout.splitlines()),"unexpected loaded LaunchAgent path")
            return True
        # Refuse ambiguous manager failures, not just arbitrary nonzero status.
        require(p.returncode==113 or "Could not find service" in p.stderr,"cannot inspect LaunchAgent")
        return False
    def no_v2(self):
        self.domain_ok()
        require(not self.loaded(self.domain+"/com.onepiecs.longbridge-hub"),"unload default V2 and stop all other account owners first")
    def cli(self,op,capture=False):
        return subprocess.run([str(self.bin),op,"--env-file",str(self.cfg)],capture_output=capture,text=True,timeout=320 if op=="auth" else 10)
    def quiescent(self):
        require(self.cli("quiescent",True).returncode==0,"owner or loopback port not quiescent")
    def ready(self,require_auth=False,emit=True):
        p=self.cli("status",True)
        if p.returncode not in (0,2):return False
        try: v=json.loads(p.stdout)
        except ValueError:return False
        ok=v.get("process_liveness") is True and (v.get("authenticated_status")=="ok" or
            (not require_auth and v.get("authenticated_status")=="auth_required"))
        if ok and emit: print(p.stdout.strip())
        return ok
    def stop(self):
        self.domain_ok()
        if self.loaded(self.service):
            require(self.ctl("bootout",self.service).returncode==0,"LaunchAgent bootout failed")
        require(not self.loaded(self.service),"LaunchAgent remains loaded")
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            if self.cli("quiescent",True).returncode==0:return
            time.sleep(0.5)
        raise ValueError("cannot confirm stopped owner")
    def start(self,require_auth=False):
        self.no_v2()
        if self.loaded(self.service) and self.ready(require_auth):return
        if self.loaded(self.service): self.stop()
        self.quiescent()
        require(self.cli("doctor",True).returncode==0,"offline preflight failed")
        try:
            require(self.ctl("bootstrap",self.domain,str(self.plist)).returncode==0,"bootstrap failed")
            if not self.spec["RunAtLoad"]:
                require(self.ctl("kickstart",self.service).returncode==0,"kickstart failed")
            deadline=time.monotonic()+25
            while time.monotonic()<deadline:
                if self.ready(require_auth) and self.loaded(self.service):return
                time.sleep(0.5)
            raise ValueError("authenticated readiness failed")
        except (ValueError,subprocess.SubprocessError):
            self.stop()
            raise
    def login(self,on):
        # This changes future login behavior, not the current loaded instance.
        if on:
            self.no_v2()
            require(not os.path.lexists(self.plist.parent/"com.onepiecs.longbridge-hub.plist"),"retire default V2 login plist before enabling V3")
        self.spec["RunAtLoad"]=on
        fd,tmp=tempfile.mkstemp(prefix=".v3-agent.",dir=self.plist.parent)
        try:
            with os.fdopen(fd,"wb") as f:
                plistlib.dump(self.spec,f)
                f.flush();os.fsync(f.fileno())
            os.replace(tmp,self.plist)
        finally:
            if os.path.exists(tmp):os.unlink(tmp)
        print("Login startup "+("enabled" if on else "disabled")+"; current service unchanged")
    def execute(self,op):
        if os.path.lexists(self.guard):private(self.guard,0o600)
        fd=os.open(self.guard,os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
        with os.fdopen(fd,"r+b") as f:
            fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
            self.validate()
            if op=="start":self.start()
            elif op=="stop":self.stop()
            elif op=="restart":self.no_v2();self.stop();self.start()
            elif op=="auth":
                self.no_v2();self.stop()
                require(self.cli("doctor",True).returncode==0,"offline preflight failed")
                require(self.cli("auth").returncode==0,"authorization failed; left stopped")
                self.start(True)
                if self.cli("permissions").returncode!=0:
                    print("V3 authorized; cached permission profile unavailable",file=sys.stderr)
            elif op=="status":return self.cli("status").returncode
            elif op in ("enable","disable"):self.login(op=="enable")
            elif op=="uninstall":
                retired=self.plist.with_suffix(".plist.retired")
                require(not os.path.lexists(retired),"retired plist already exists")
                self.stop()
                os.link(self.plist,retired);self.plist.unlink()
                print("V3 LaunchAgent retired; config, data, binary and credentials retained")
            else:raise ValueError("unknown operation")
        return 0

if __name__=="__main__":
    os.umask(0o077)
    try:
        require(sys.platform=="darwin" and os.getuid()!=0 and len(sys.argv)==2,"non-root macOS required")
        sys.exit(Service(Path.home()).execute(sys.argv[1]))
    except (ValueError,OSError,subprocess.SubprocessError):
        print("V3 macOS operation refused or failed; inspect service and retained files",file=sys.stderr)
        sys.exit(1)
