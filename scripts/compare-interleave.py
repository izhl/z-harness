"""对照干扰和无干扰的跨会话接管。在临时归档复用同一交错写入负载。"""
import argparse
import json
import os
from pathlib import Path
import runpy
import subprocess
import tempfile
import time
import uuid
import zipfile

ROOT = Path(__file__).resolve().parents[1]
helper = runpy.run_path(str(ROOT / "scripts/compare-handoff.py"))
MODES = helper["MODES"]
BASE = "a63aee906f7ed57bd1b3bc614c71c53b65037436"
EXTRA = """
if i==0 && os.Args[2]!="none" {
    rt,scope,other:=w.rt,ports.TenantID(tenant),ports.SessionID("other")
    if os.Args[2]=="tenant"{
        scope,other="other",id
        cfg:=w.model.config(w.store)
        cfg.TenantID=scope
        var err error
        rt,err=core.New(cfg)
        check(err)
        defer rt.Close(ctx)
    }
    h,err:=rt.Create(ctx,ports.CreateOptions{TenantID:scope,SessionID:other})
    check(err)
    check(h.Dispose(ctx))
}
"""


def build(tmp, rev, side, race=False):
    tmp.mkdir()
    archive = tmp / "source.zip"
    subprocess.run(["git", "archive", "--format=zip", "-o", archive, rev], cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as z:
        z.extractall(tmp)
    hand, growth = helper["SAMPLE"], helper["growth"]["SAMPLE"]
    (tmp / growth).write_text((ROOT / growth).read_text().replace("func main()", "func growthMain()"))
    s = (ROOT / hand).read_text()
    marker = "stop = measure(w.store, &restore)"
    if s.count(marker) != 1:
        raise ValueError("交接测点改变")
    (tmp / hand).write_text(s.replace(marker, EXTRA + marker))
    helper["growth"]["instrument"](tmp, side == "full")
    binary = tmp / "probe"
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", *(["-race"] if race else []),
                    "-o", binary, growth, hand], cwd=tmp, check=True)
    return binary


def sample(folder, program, version, mode, variant, side, order, trial, race):
    uid = uuid.uuid4().hex
    dest = folder / (uid + ".json")
    record = dict(uid=uid, order=order, trial=trial, mode=mode, variant=variant, side=side, race=race,
                  toolchain=version, procs=4, program=helper["digest"](program),
                  runner=helper["digest"](Path(__file__)), start=time.time_ns())
    dest.write_text(json.dumps(record))
    result = helper["execute"](program, os.environ.copy(), mode, variant)
    record.update(ended=time.time_ns(), raw=helper["sha"](result), result=result)
    dest.write_text(json.dumps(record))
    rows = result["rows"]
    a, q, b = rows
    n = int(mode[6:])
    roots = n if mode.startswith("branch") else 0
    expected = 19*n+2+2*bool(roots)
    if ([r["phase"] for r in rows] != ["active","quiet","busy"] or b["writes"] != n or
            any(r["events"] != expected or r["checks"] != roots * expected or
                r["event_digest"] != a["event_digest"] for r in rows)
            or not b["release_digest"] or b["release_digest"] != q["release_digest"]
            or b["release_checks"] != roots):
        raise RuntimeError(f"语义不符 {uid}")
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--candidate")
    parser.add_argument("--race", action="store_true")
    args = parser.parse_args()
    args.folder.mkdir(parents=True, exist_ok=False)
    os.environ.update(GOMAXPROCS="4", GOENV="off", GOWORK="off", GOPROXY="off", GOTOOLCHAIN="local", GOFLAGS="")
    version = subprocess.check_output(["go","version"]).decode().strip()
    with tempfile.TemporaryDirectory() as tmp:
        revs = {"old": BASE}
        if args.candidate:
            revs.update(new=args.candidate, full=args.candidate)
        programs = {k:build(Path(tmp)/k, v, k, args.race) for k,v in revs.items()}
        order = 0
        for i in range(1 if args.race else 3):
            for mode in MODES:
                for variant in ("none","session","tenant"):
                    sides = ["old","new"] if args.candidate else ["old"]
                    if i == 1:
                        sides.reverse()
                    if args.candidate and i == 0:
                        sides.append("full")
                    for side in sides:
                        order += 1
                        sample(args.folder, programs[side], version, mode, variant, side, order, i+1, args.race)


if __name__ == "__main__":
    main()
