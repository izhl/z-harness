"""在独立归档中测量共享 JSONL 的读写等待、连续接管和资源回收。"""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile
import time
import uuid
import zipfile

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "scripts/testdata"
BASE = "a63aee906f7ed57bd1b3bc614c71c53b65037436"


def change(file, old, new):
    s = file.read_text()
    if s.count(old) != 1:
        raise ValueError(f"测点不唯一 {file.name} {old}")
    file.write_text(s.replace(old, new))


def instrument(root):
    folder = root / "internal/sessionlog/jsonl"
    store = folder / "store.go"
    old = "last   handoff" in store.read_text()
    counting = ("if s.last.chain!=nil {return 1};return 0" if old else "return len(s.handoffs)")
    (folder / "meters.go").write_text((DATA / "meters.go.txt").read_text().replace("PROOFS", counting))
    change(store, '"sync"', '')
    change(store, 'sync.Mutex', 'measuredMutex')
    change(folder / "handles.go", 'err = w.file.Sync()\n', 'err = timedSync(w.file)\n')
    change(store, 'snap, err := w.scan(ctx, io.TeeReader(f, w.history), view != nil)',
           't0:=time.Now();snap, err := w.scan(ctx, io.TeeReader(f, w.history), view != nil);scanNS.Add(time.Since(t0).Nanoseconds())')
    cursor = folder / "cursor.go"
    change(cursor, '"os"', '"os";"time"')
    marker = 'func (c *Cursor) Check(ctx context.Context) error {'
    change(cursor, marker, marker + '\n t0:=time.Now();defer func(){verifyNS.Add(time.Since(t0).Nanoseconds())}()')


def build(tmp, rev, race=False, full=False):
    source = tmp / "repo"
    archive = tmp / "src.zip"
    subprocess.run(["git", "archive", "--format=zip", "-o", archive, rev], cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as z:
        z.extractall(source)
    instrument(source)
    if full:
        cursor = source / "internal/sessionlog/jsonl/cursor.go"
        change(cursor, "if c.provenAppend(info, epoch) {", "if false && c.provenAppend(info, epoch) {")
    dest = source / "scripts/testdata"
    files = ["growth.go", "handoff.go", "pressure.go"]
    for file in files:
        (dest / file).write_bytes((DATA / file).read_bytes())
    g, h = dest / files[0], dest / files[1]
    change(g, "func main()", "func growthMain()")
    change(g, "type coverage struct {", "type coverage struct {\nparent ports.SessionID")
    change(g, "a.SourceSessionID != id", "a.SourceSessionID != c.parent")
    change(h, "func main()", "func handoffMain()")
    change(h, "func (w *workload) seed() {",
           "func (w *workload) seed() {\ntenant,id:=w.rtTenant,ports.SessionID(w.prefix+id)")
    change(h, "type workload struct {", "type workload struct {\nrtTenant ports.TenantID\nprefix string")
    for token in ('"source"', '"seed"'):
        change(h, 'fmt.Sprint('+token+', i)', 'fmt.Sprint(w.prefix,'+token+', i)')
    change(h, 'ID: "branch"', 'ID: ports.CommandID(w.prefix+"branch")')
    change(h, "func persisted(s *jsonl.Store", "func persistedTenant(tenant ports.TenantID,s *jsonl.Store")
    change(h, "func handoffMain()", """func persisted(s *jsonl.Store, id ports.SessionID, end ports.EventSeq) string {
        return persistedTenant(tenant, s, id, end)
    }
    func handoffMain()""")
    binary = tmp / "probe"
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", *(["-race"] if race else []),
                    "-o", binary, *files], cwd=dest, check=True)
    return binary


def case(mode, order, size, readers, variant="split"):
    return dict(Mode=mode, Schedule=order, Size=size, Readers=readers, Variant=variant)


SHORT = [case(m, p, s, r) for m in ("double8", "branch4")
         for p, s, r in (("paired", 1, 1), ("paired", 1, 32), ("paired", 8, 4), ("batch", 8, 4))]
SHORT += [case("double8", "batch", 8, 4, v) for v in ("tenant", "runtime", "slow")]
LONG = [case(m, p, 2, 4) for m in ("double32", "branch16") for p in ("paired", "batch")]
LONG += [case(m, "batch", 2, 4, "middle") for m in ("double32", "branch16")]
SOAK = [c for c in SHORT + LONG if c["Readers"] == 4 and c["Variant"] == "split"]


def sha(p):
    with p.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def trial(binary, folder, cases, seconds, seq, info):
    folder.mkdir(exist_ok=True, parents=True)
    uid = uuid.uuid4().hex
    raw = folder / (uid + ".jsonl.gz")
    log = folder / (uid + ".json")
    args = [binary, str(seconds), json.dumps(cases)]
    meta = dict(**info, uid=uid, order=seq, cases=cases, seconds=seconds, start=time.time_ns())
    log.write_text(json.dumps(meta))
    with (folder / (uid + ".partial")).open("x+b") as tmp, (folder / (uid + ".stderr")).open("xb") as err:
        result = subprocess.run(args, stdout=tmp, stderr=err, timeout=seconds+360)
        meta.update(exit=result.returncode, ended=time.time_ns())
        tmp.seek(0)
        with gzip.open(raw, "xb", compresslevel=2) as saved:
            for line in tmp:
                saved.write(line)
    (folder / (uid + ".partial")).unlink()
    meta.update(raw=sha(raw))
    log.write_text(json.dumps(meta, indent=2))
    result.check_returncode()
    print(log, flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path)
    p.add_argument("--rev", default=BASE)
    p.add_argument("--suite", choices=["matrix", "soak", "smoke"], default="smoke")
    p.add_argument("--count", type=int, default=1)
    p.add_argument("--race", action="store_true")
    p.add_argument("--full", action="store_true")
    args = p.parse_args()
    os.environ.update(GOMAXPROCS="4", GOENV="off", GOWORK="off", GOPROXY="off", GOTOOLCHAIN="local", GOFLAGS="")
    rev = subprocess.check_output(["git", "rev-parse", "--verify", "--end-of-options", args.rev+"^{commit}"], cwd=ROOT).decode().strip()
    with tempfile.TemporaryDirectory() as name:
        binary = build(Path(name), rev, args.race, args.full)
        info = dict(go=subprocess.check_output(["go","version"]).decode().strip(), rev=rev,
                    binary=sha(binary), race=args.race, full=args.full, host=platform.platform(),
                    procs=4, suite=args.suite, files={f.name:sha(f) for f in
                    [Path(__file__), *(DATA / n for n in ("growth.go","handoff.go","pressure.go","meters.go.txt"))]})
        for i in range(args.count):
            cases = SOAK if args.suite != "matrix" else SHORT + LONG
            order = cases if i%2 == 0 else list(reversed(cases))
            if args.suite == "matrix":
                for j, item in enumerate(order):
                    trial(binary, args.folder, [item], 0, i*len(order)+j+1, info)
            else:
                trial(binary, args.folder, order, 1800 if args.suite == "soak" else 0, i+1, info)


if __name__ == "__main__":
    main()
