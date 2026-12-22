#!/usr/bin/env python3
"""对照完整追赶、释放后排空、恢复接管、拒绝尾段和父前缀的读取成本。"""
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
OLD = "ff65289fbdfa0567ec6e725728cd73e21d0f85c1"
SAMPLE = Path("scripts/testdata/compound.go")
MODES = ("plain", "read", "readReject", "fork")
lib = runpy.run_path(str(ROOT / "scripts/compare-reads.py"))
check, digest, execute = (lib[k] for k in ("check", "digest", "execute"))


def instrument(dest):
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
    patch(dest / SAMPLE, "var watch = func(*meter) {}", """var watch = func(m *meter) {
        jsonl.Opened,jsonl.Decoded=nil,nil
        if m!=nil {jsonl.Opened,jsonl.Decoded=&m.Opens,&m.Decoded}
    }""")


def build(tmp, env, rev, name):
    dest, archive = tmp/name, tmp/(name + ".zip")
    subprocess.run(["git", "archive", "--format=zip", "-o", archive, rev], cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as z:
        z.extractall(dest)
    if name == "old":
        (dest/SAMPLE).write_bytes((ROOT/SAMPLE).read_bytes())
    instrument(dest)
    binary = tmp/(name + "-compound")
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-o", binary, SAMPLE],
                   env=env, cwd=dest, check=True)
    return binary


def run(binary, env, *args):
    return {mode: execute(binary, env, mode, *args) for mode in MODES}


def phases(mode):
    return ("active", "released", "reconnected") if mode in ("plain", "read") else ("active",)


def validate(run, version, full):
    check(set(run) == set(MODES), "负载缺失")
    for mode, record in run.items():
        rows = record["rows"]
        check(record["rss"] > 0 and [r["phase"] for r in rows] == list(phases(mode)), "排空阶段或峰值缺失")
        for i, row in enumerate(rows):
            counts = {"plain": (32, 610, 32, 0, 32), "read": (8, 209, 11, 1, 9),
                      "readReject": (8, 216, 11, 1, 10), "fork": (8, 155, 16, 0, 9)}
            check(tuple(row[k] for k in ("turns", "events", "calls", "effects", "receipts")) == counts[mode]
                  and row["messages"] == 2*row["calls"] and row["mode"] == mode, "模型、工具、回执或事件异常")
            # 事件含随机 ID 与实时时钟。逐帧的内容与顺序在进程内按同一批尾核对。
            ref = full[mode]["rows"][0]
            check(row["matched"] is True and len(row["event_digest"]) == 64
                  and row["event_digest"] == rows[0]["event_digest"] and len(row["fingerprint"]) == 64
                  and row["charged"] > 0 and row["cost"] == 0 and row["sent_bytes"] > 0
                  and all(row[k] == ref[k] for k in ("charged", "sent_bytes", "fingerprint")),
                  "回放与订阅不同或完整路径语义不符")
            check(row["file"] > (rows[i-1]["file"] if i else 0) and (row["parent"] > 0) == (mode == "fork"),
                  "释放、接管或分叉文件长度不符")
            for field in ("inject", "replay", "metric", "restore", "release"):
                m = row[field]
                active = {"release": i > 0, "restore": i == 2 or mode == "fork"}.get(field, True)
                parts = ("Scanned", "PageBytes", "Initial", "Tail", "Prefix", "Commands")
                numeric = parts + ("Bytes", "Opens", "Decoded", "Heap", "NS", "PrefixCalls", "TailCalls", "Scans", "Pages")
                check(all(type(m[k]) is int and m[k] >= 0 for k in numeric)
                      and sum(m[k] for k in parts) == m["Bytes"]
                      and sum((m["Ancestors"] or {}).values()) == m["Prefix"]
                      and all((m[k] > 0) == active for k in ("NS", "Heap", "Opens"))
                      and (m["Bytes"] > 0) == (m["Decoded"] > 0) == (active and field != "release"),
                      "计数缺失或分层字节不符")
            metric = row["metric"]
            check((row["inject"]["Tail"] == 0) == (version == "full"), "完整校验对照未生效")
            if version == "old":
                scans = 1 if not i else (29 if mode == "plain" else 220)
                check(metric["Scans"] == scans, "旧订阅基线全扫次数变化")
                if mode == "readReject":
                    check(metric["TailCalls"] == 216 and metric["Tail"] > 20_000_000, "旧拒绝尾段不符")
                if mode == "fork":
                    check(metric["PrefixCalls"] == 155 and metric["Prefix"] == 155*row["parent"], "旧祖先读取不符")
            if version == "new" and mode in ("readReject", "fork"):
                target = "Tail" if mode == "readReject" else "Prefix"
                check(metric[target] > 0 and metric[target+"Calls"] > 0, "缺少真实复核")


def criteria():
    limits = {}
    for mode in MODES:
        limits[mode+".rss"] = [1.25, 2*1024**2]
        for phase in phases(mode):
            key = mode + "." + phase + "."
            limits[key+"Scans"] = [0, 2]
            limits[key+"NS"] = [1.25, 15_000_000]
            if phase != "active":
                limits[key+"Bytes"] = [.20, 0]
            elif mode in ("readReject", "fork"):
                limits[key+"Bytes"] = [.50, 0]
                target = "Tail" if mode == "readReject" else "Prefix"
                limits[key+target] = limits[key+target+"Calls"] = [.25, 0]
            else:
                limits[key+"Bytes"] = [1.10, 65536]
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

    with tempfile.TemporaryDirectory(prefix="compound-") as d:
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
        full = run(progs["new"], env, "full")
        checks = evaluate(pairs, full)
        check(commit == git("rev-parse", "HEAD") and not git("status", "--porcelain"), "候选变化")
        print(json.dumps(dict(**metadata, source_commit=commit, checks=checks, pairs=pairs, full=full,
                              programs={k:digest(v) for k,v in progs.items()}), indent=2))
        return int(not all(r["passed"] for r in checks.values()))


if __name__ == "__main__":
    sys.exit(main())
