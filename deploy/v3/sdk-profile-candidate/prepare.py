#!/usr/bin/env python3
"""Create a reviewable isolated SDK candidate from the checksum-pinned module."""
import json
import pathlib
import shutil
import stat
import sys

here=pathlib.Path(__file__).resolve().parent
meta=json.loads(pathlib.Path(sys.argv[1]).read_text())
if (meta.get("Path"),meta.get("Version"),meta.get("Sum"),meta.get("GoModSum"))!=(
    "github.com/longbridge/openapi-go","v0.33.0","h1:zJzv9ztLNTems3sVLUZGnFhhsabBO2Tc8S5Lo9FjMao=","h1:B7V5X6lb+NYtIgs+wt4A6FuSewqq9Kb+30LtjoyQtlo="):
    raise SystemExit("Unexpected SDK identity")
dst=pathlib.Path(sys.argv[2])
shutil.copytree(meta["Dir"],dst)
for p in [dst,*dst.rglob("*")]:
    if p.is_symlink(): raise SystemExit("Unexpected SDK symlink")
    p.chmod(p.stat().st_mode|stat.S_IWUSR)
core=dst/"quote/core.go"
s=core.read_text()
def replace(a,b):
    global s
    if s.count(a)!=1:raise SystemExit("Pinned SDK patch anchor mismatch")
    s=s.replace(a,b,1)
replace("\tuserProfile   *UserProfile\n","\tuserProfile   *UserProfile\n\trawStartupProfile *quotev1.UserQuoteProfileResponse\n")
replace("\tquoteProfile = &UserProfile{}\n\t// nolint:govet\n\terr = util.Copy(&quoteProfile, ret)\n\treturn","\tc.rawStartupProfile = &ret\n\treturn legacyProfile(&ret), nil")
core.write_text(s)
for name in ("extension.go","extension_test.go"):
    p=dst/"quote"/("hub_profile_"+name)
    if p.exists():raise SystemExit("SDK extension path conflict")
    p.write_text((here/(name+".txt")).read_text())
