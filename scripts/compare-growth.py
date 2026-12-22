#!/usr/bin/env python3
"""对照旧订阅与新写者交错追加，以及多来源逐帧授权的开销。"""
import argparse
import json
from pathlib import Path
import runpy
from statistics import median
import subprocess
import sys
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
OLD = "6dbdf543db935014c4b50150c590d309897ac025"
SAMPLE = Path("scripts/testdata/growth.go")
MODES = ("growth8", "growth16", "growth32", "access4", "access8", "access16")
lib = runpy.run_path(str(ROOT / "scripts/compare-reads.py"))
check, digest, execute = (lib[k] for k in ("check", "digest", "execute"))


def instrument(dest, full):
    """两份临时源码仅在已有成功打开和批次解码点添加计数，不改变存储行为。"""
    def patch(path, before, after):
        text = path.read_text()
        check(text.count(before) == 1, f"计数点不唯一 {before}")
        path.write_text(text.replace(before, after))

    storage = dest / "internal/sessionlog/jsonl"
    patch(storage / "files.go", "func privateFile(", "var Opened,Decoded *int64\nfunc privateFile(")
    patch(storage / "files.go", "opened, err := f.Stat()", "if Opened!=nil { *Opened++ }; opened, err := f.Stat()")
    patch(storage / "codec.go", "batch.BatchHash = tail.Hash",
          "if Decoded!=nil { *Decoded++ }; batch.BatchHash = tail.Hash")
    signature = "func (s *State) readAccesses(prefix int) []ports.ContextAccess {"
    patch(dest / "internal/projection/reads.go", signature,
          "var GrowthBuilds *int64\n"+signature+"\nif GrowthBuilds!=nil { *GrowthBuilds++ }")
    patch(dest / SAMPLE, 'import (', 'import (\n"github.com/izhl/z-harness/internal/projection"')
    if full:
        # 在候选的另一个隔离归档中关闭两个复用分支，其余语义完全相同。
        patch(storage / "cursor.go", "if c.provenAppend(", "if false && c.provenAppend(")
        patch(dest / "internal/agent/fork.go", "if cache.matches(", "if false && cache.matches(")
    patch(dest / SAMPLE, "var watch = func(*meter) {}", """var watch = func(m *meter) {
        jsonl.Opened,jsonl.Decoded,projection.GrowthBuilds=nil,nil,nil
        if m!=nil {jsonl.Opened,jsonl.Decoded,projection.GrowthBuilds=&m.Opens,&m.Decoded,&m.Builds}
    }""")


def build(tmp, env, rev, name):
    dest, archive = tmp/name, tmp/(name + ".zip")
    subprocess.run(["git", "archive", "--format=zip", "-o", archive, rev], cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as z:
        z.extractall(dest)
    if name == "old":
        (dest/SAMPLE).write_bytes((ROOT/SAMPLE).read_bytes())
    instrument(dest, name == "full")
    binary = tmp/(name + "-growth")
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-o", binary, SAMPLE],
                   env=env, cwd=dest, check=True)
    return binary


def run(binary, env, *args):
    return {mode: execute(binary, env, mode, *args) for mode in MODES}


def phases(mode):
    return ("active", "quiet", "busy") if mode.startswith("growth") else ("active", "reconnected")


def validate(run, version, full):
    check(set(run) == set(MODES), "负载缺失")
    for mode, record in run.items():
        rows = record["rows"]
        check(record["rss"] > 0 and [r["phase"] for r in rows] == list(phases(mode)), "阶段或峰值缺失")
        n = int(mode[6:])
        roots = n if mode.startswith("access") else 0
        events = 38*n+21 if roots else 19*n+2
        calls = 2*n+1 if roots else n
        for i, row in enumerate(rows):
            busy = row["phase"] == "busy"
            check(tuple(row[k] for k in ("turns", "events", "calls", "effects", "receipts", "writes")) ==
                  (n, events, calls, roots, n+bool(roots), n*busy) and row["messages"] == 2*calls
                  and row["mode"] == mode, "模型、工具、回执或事件异常")
            ref = full[mode]["rows"][0]
            check(row["matched"] is True and len(row["event_digest"]) == 64
                  and row["event_digest"] == rows[0]["event_digest"] and len(row["fingerprint"]) == 64
                  and row["charged"] > 0 and row["cost"] == 0 and row["sent_bytes"] > 0
                  and all(row[k] == ref[k] for k in ("charged", "sent_bytes", "fingerprint")),
                  "回放与订阅不同或完整路径语义不符")
            check(row["file"] > (rows[i-1]["file"] if i else 0)
                  and len(row["release_digest"]) == 64*bool(i)
                  and (not i or row["release_digest"] == rows[1]["release_digest"]), "释放边界异常")
            check(row["source_seq"] == [22+38*j for j in range(roots)]
                  and row["source_masks"] == [(1 << roots)-1]*events
                  and row["checks"] == roots*events, "逐帧来源或回调次数不符")
            for field in ("inject", "replay", "metric", "restore", "release", "extra"):
                m = row[field]
                active = {"release": i > 0, "restore": i > 0, "extra": busy}.get(field, True)
                parts = ("Scanned", "PageBytes", "Initial", "Tail", "Prefix", "Commands")
                numeric = parts + ("Bytes", "Opens", "Decoded", "Heap", "NS", "PrefixCalls", "TailCalls",
                                   "Scans", "Pages", "Builds", "Alloc")
                check(all(type(m[k]) is int and m[k] >= 0 for k in numeric)
                      and sum(m[k] for k in parts) == m["Bytes"]
                      and sum((m["Ancestors"] or {}).values()) == m["Prefix"]
                      and all((m[k] > 0) == active for k in ("NS", "Heap", "Alloc", "Opens"))
                      and (m["Bytes"] > 0) == (active and field != "release")
                      and (m["Decoded"] > 0) == (active and field not in ("release", "extra")),
                      f"{mode}/{row['phase']}/{field} 计数缺失或分层字节不符")
            metric = row["metric"]
            check(metric["Scans"] == 1 and metric["Pages"] > 0, "订阅页缺失")
            if roots:
                check(0 < metric["Builds"] <= events and (version == "new" or metric["Builds"] == events),
                      "来源描述构建次数异常")
            if i:
                check(metric["TailCalls"] > 0 and metric["Tail"] > 0, "缺少原批尾复核")
                if version != "new":
                    check(metric["TailCalls"] == 1+n*busy and
                          metric["Tail"] == rows[1]["metric"]["Tail"]*(1+n*busy), "未复现完整前缀复核")


def criteria():
    limits = {}
    for mode in MODES:
        limits[mode+".rss"] = [1.25, 2*1024**2]
        for phase in phases(mode):
            key = mode + "." + phase + "."
            limits[key+"Scans"] = [0, 2]
            limits[key+"NS"] = [1.25, 15_000_000]
            if phase == "busy":
                limits[key+"Bytes"] = [.30, 0]
                limits[key+"Tail"] = limits[key+"TailCalls"] = [.20, 0]
            else:
                limits[key+"Bytes"] = [1.10, 65536]
            if mode.startswith("access"):
                limits[key+"Builds"] = [.10, 0]
                limits[key+"Alloc"] = [.98, 0]
    return limits


def evaluate(pairs, full):
    check(len(pairs) >= 3, "至少三组对照")
    validate(full, "full", full)
    for pair in pairs:
        for version in ("old", "new"):
            validate(pair[version], version, full)
    results = {}
    for key, (ratio, addition) in criteria().items():
        mode, *phase, field = key.split(".")
        def value(record):
            if field == "rss":
                return record["rss"]
            return record["rows"][phases(mode).index(phase[0])]["metric"][field]
        stat = max if field == "Scans" else median
        a, b = [stat(value(pair[v][mode]) for pair in pairs) for v in ("old", "new")]
        limit = a*ratio + addition
        results[key] = dict(old=a, new=b, limit=limit, passed=b <= limit)
    return results


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pairs", type=int, default=3)
    ap.add_argument("--baseline-only", action="store_true")
    args = ap.parse_args()
    check(args.pairs >= 3, "至少三组对照")

    def git(*cmd):
        return subprocess.check_output(["git", *cmd], cwd=ROOT, text=True).strip()

    with tempfile.TemporaryDirectory(prefix="growth-") as d:
        tmp, env = Path(d), lib["environment"](d)
        metadata = dict(lib["metadata"](env), baseline=OLD, probe_sha256=digest(ROOT/SAMPLE),
                        runner_sha256=digest(Path(__file__)))
        old = build(tmp, env, OLD, "old")
        if args.baseline_only:
            runs = [run(old, env) for _ in range(args.pairs)]
            for result in runs:
                validate(result, "old", runs[0])
            print(json.dumps(dict(**metadata, program=digest(old), runs=runs), indent=2))
            return 0
        commit = git("rev-parse", "HEAD")
        check(commit != OLD and not git("status", "--porcelain"), "须使用干净候选")
        git("merge-base", "--is-ancestor", OLD, commit)
        progs = {"old": old, "new": build(tmp, env, commit, "new")}
        pairs = []
        for i in range(args.pairs):
            pair = {"old": {}, "new": {}}
            for mode in MODES:
                print("pair", i+1, mode, file=sys.stderr, flush=True)
                for k, prog in progs.items():
                    pair[k][mode] = execute(prog, env, mode)
            pairs.append(pair)
        progs["full"] = build(tmp, env, commit, "full")
        full = run(progs["full"], env)
        checks = evaluate(pairs, full)
        check(commit == git("rev-parse", "HEAD") and not git("status", "--porcelain"), "候选变化")
        print(json.dumps(dict(**metadata, source_commit=commit, checks=checks, pairs=pairs, full=full,
                              programs={k:digest(v) for k,v in progs.items()}), indent=2))
        return int(not all(r["passed"] for r in checks.values()))


if __name__ == "__main__":
    sys.exit(main())
