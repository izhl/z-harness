#!/usr/bin/env python3
"""离线、交替运行两个独立归档。只给历史版的读取边界附加字节计数。"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
from statistics import median
import subprocess
import sys
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
OLD = "32cf66fed35915fe37f89f66e5244afc466b4a89"
SAMPLE = Path("scripts/testdata/scale.go")
# 各程序单独计峰值。macOS 返回字节，Linux 返回 KiB。
RUN = """import json, resource, subprocess, sys
raw = subprocess.check_output(sys.argv[1:], text=True, timeout=540)
rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
print(json.dumps(dict(rss=rss if sys.platform=='darwin' else rss*1024,
                      rows=[json.loads(line) for line in raw.splitlines()])))"""


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build(tmp, env, rev, name):
    dest, archive = tmp / name, tmp / (name + ".zip")
    subprocess.run(["git", "archive", "--format=zip", "-o", archive, rev], cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as z:
        z.extractall(dest)
    if name == "old":
        # 旧读取器没有计数回调。以文件当前位置计实际读量，包括 bufio 的预读。
        sample = dest / SAMPLE
        sample.parent.mkdir(parents=True, exist_ok=True)
        sample.write_bytes((tmp / "new" / SAMPLE).read_bytes())
        target = dest / "internal/sessionlog/jsonl/store.go"
        data = target.read_text()
        for anchor, addition in [
            ("type Store struct {", "ObserveRead func(ports.SessionID,string,int64,ports.EventSeq)"),
            ("snap, err := st.scan(ctx, f, true)",
             'if s.ObserveRead!=nil {n,e:=f.Seek(0,1);if e!=nil{return nil,e};s.ObserveRead(id,"scan",n,snap.seq)}'),
        ]:
            check(data.count(anchor) == 1, "历史计数点不唯一")
            data = data.replace(anchor, anchor + "\n" + addition)
        target.write_text(data)
    binary = tmp / (name + "-scale")
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-o", binary, SAMPLE],
                   env=env, cwd=dest, check=True)
    return binary


def execute(binary, env, *args):
    data = json.loads(subprocess.check_output([sys.executable, "-c", RUN, binary, *args],
                                             env=env, cwd=binary.parent, timeout=560))
    return data


def validate(data):
    rows = data["rows"]
    check([r["turns"] for r in rows] == [8, 16, 32, 64, 96, 12, 12], "规模不一致")
    check(len({(r["branch8"]["fingerprint"], r["branch8"]["child_bytes"]) for r in rows[:5]}) == 1,
          "父续写改变了子分支")
    for i, r in enumerate(rows):
        tools = i >= 5
        check(r["calls"] == r["turns"] * (2 if tools else 1) and r["messages"] == 2*r["calls"]
              and r["effects"] == (12 if tools else 0), "消息、派发或工具计数异常")
        check(r["inject_reads"]["Bytes"] > 0 and r["replay_reads"]["Bytes"] > 0, "读量缺失")
        if not tools:
            check(r["branch8"]["messages"] == 16 and r["version"] == 0, "受保护消息或种子丢失")


def evaluate(pairs, full):
    check(len(pairs) >= 3, "至少三组对照")
    validate(full)
    for pair in pairs:
        validate(pair["old"])
        validate(pair["new"])

    def med(ver, key, i=4):
        def value(run):
            item = run if key == "rss" else run["rows"][i]
            for field in key.split("."):
                item = item[field]
            return item
        return median(value(p[ver]) for p in pairs)

    results = {}
    for key, limit in [("inject_reads.Bytes", .5), ("inject_ns", 1.1), ("replay_ns", 1.1), ("rss", 1.25)]:
        a, b = med("old", key), med("new", key)
        results[key] = dict(old=a, new=b, ratio=b/a, limit=limit, passed=0 < b <= a*limit)
    for path in ["replay", "two_events"]:
        key = "branch8." + path + ".Bytes"
        a, b = med("new", key, 0), med("new", key)
        results[key] = dict(at8=a, at96=b, limit=a+65536, passed=0 < b <= a+65536)
    for key in ["sent_bytes", "inject_reads.Bytes"]:
        a, b = med("new", key, 5), med("new", key, 6)
        limit = a/2 if key == "sent_bytes" else a
        results["tools." + key] = dict(off=a, on=b, limit=limit, passed=0 < b < a and b <= limit)
    for pair in pairs:
        for row, ref in zip(pair["new"]["rows"], full["rows"]):
            check(row["fingerprint"] == ref["fingerprint"], "优化改变消息、视图、回执或效果")
            check(row["inject_reads"]["Tail"] > 0 and ref["inject_reads"]["Tail"] == 0,
                  "未执行增量或完整回放对照")
            if "branch8" in row:
                branch = row["branch8"]
                check(branch["fingerprint"] == ref["branch8"]["fingerprint"], "分支语义不一致")
                check(branch["two_events"]["Prefix"] > 0 and all(
                    0 < branch[p]["Bytes"] and branch[p]["DecodedParent"] <= branch["through"]
                    for p in ("replay", "two_events")), "分支缺失校验或解码越界")
    return results


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pairs", type=int, default=3)
    args = ap.parse_args()
    check(args.pairs >= 3, "至少三组对照")
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()
    commit = git("rev-parse", "HEAD")
    check(not git("status", "--porcelain") and commit != OLD, "须使用干净候选")
    git("merge-base", "--is-ancestor", OLD, commit)
    with tempfile.TemporaryDirectory(prefix="scale-") as d:
        tmp = Path(d)
        env = dict(HOME=d, TMPDIR=d, PATH=os.environ["PATH"], GOWORK="off", GOTOOLCHAIN="local",
                   GOPROXY="off", GOENV="off", GOSUMDB="off", GOMAXPROCS="4",
                   GOCACHE=os.environ.get("GOCACHE", str(tmp/"cache")))
        progs = {k: build(tmp, env, v, k) for k, v in [("new", commit), ("old", OLD)]}
        pairs = []
        for i in range(args.pairs):
            pair = {}
            for k in ("old", "new"):
                print("pair", i+1, k, file=sys.stderr, flush=True)
                pair[k] = execute(progs[k], env)
            pairs.append(pair)
        full = execute(progs["new"], env, "full")
        result = evaluate(pairs, full)
        check(commit == git("rev-parse", "HEAD") and not git("status", "--porcelain"), "候选变化")
        print(json.dumps(dict(source_commit=commit, baseline=OLD, checks=result, pairs=pairs,
              full=full, machine=platform.platform(), gomaxprocs=4,
              mode="ordinary, trimpath, empty private directory per process, no warm-up",
              toolchain=subprocess.check_output(["go", "version"], env=env, text=True).strip(),
              probe_sha256=digest(tmp/"new"/SAMPLE), runner_sha256=digest(Path(__file__)),
              old_counter_sha256=digest(tmp/"old/internal/sessionlog/jsonl/store.go"),
              programs={k: digest(v) for k, v in progs.items()}), indent=2))
        return int(not all(r["passed"] for r in result.values()))


if __name__ == "__main__":
    sys.exit(main())
