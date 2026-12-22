#!/usr/bin/env python3
"""在独立 Git 归档上对照订阅、恢复和读回后的持续注入。"""
import argparse
import json
import os
from pathlib import Path
import platform
import runpy
from statistics import median
import subprocess
import sys
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
OLD = "a7e602a694a28c921277c43aa701816b96a9dd88"
SAMPLE = Path("scripts/testdata/reads.go")
MODES = ("plain", "resume", "lookup", "read")
scale = runpy.run_path(str(ROOT / "scripts/compare-scale.py"))
check, digest, execute = (scale[k] for k in ("check", "digest", "execute"))


def build(tmp, env, rev, name):
    dest, archive = tmp/name, tmp/(name + ".zip")
    subprocess.run(["git", "archive", "--format=zip", "-o", archive, rev], cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as z:
        z.extractall(dest)
    if name == "old":
        (dest/SAMPLE).write_bytes((ROOT/SAMPLE).read_bytes())
    binary = tmp/(name + "-reads")
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-o", binary, SAMPLE],
                   env=env, cwd=dest, check=True)
    return binary


def run(binary, env, *args):
    return {mode: execute(binary, env, mode, *args) for mode in MODES}


def environment(d):
    return dict(HOME=d, TMPDIR=d, PATH=os.environ["PATH"], GOWORK="off", GOTOOLCHAIN="local",
                GOPROXY="off", GOENV="off", GOSUMDB="off", GOMAXPROCS="4",
                GOCACHE=os.environ.get("GOCACHE", str(Path(d)/"cache")))


def metadata(env):
    return dict(baseline=OLD, toolchain=subprocess.check_output(["go", "version"], env=env, text=True).strip(),
                machine=platform.platform(), gomaxprocs=4, probe_sha256=digest(ROOT/SAMPLE),
                mode="ordinary, trimpath, empty private directory per process, no warm-up")

def combined(row, field):
    return row["inject"][field] + row["restore"][field]


def validate(run, version, full):
    """固定测试数据和真实累计口径。跨进程只比较确定性状态，不比较随机事件 ID。"""
    check(set(run) == set(MODES), "负载缺失")
    for mode, record in run.items():
        tools = mode in ("read", "lookup")
        rows = record["rows"]
        check(record["rss"] > 0 and [r["turns"] for r in rows] == [8, 16, 32], "缺少检查点或进程峰值")
        for i, r in enumerate(rows):
            n = r["turns"]
            check(r["mode"] == mode and r["calls"] == n + 3*tools and
                  r["messages"] == 2*r["calls"] and r["receipts"] == n + tools and
                  r["effects"] == {"lookup": 2, "read": 1}.get(mode, 0), "模型、消息、回执或工具计数异常")
            check(r["events"] == (r["last_seq"] if mode == "plain" else 2)
                  and r["last_seq"] > r["messages"] and len(r["event_digest"]) == 64, "历史补拉不完整")
            ref = full[mode]["rows"][i]
            check(len(r["fingerprint"]) == 64 and r["cost"] == 0 and
                  all(r[k] > 0 for k in ("charged", "sent_bytes", "last_request", "heap_bytes", "jsonl_bytes"))
                  and all(r[k] == ref[k] for k in ("charged", "sent_bytes", "last_request", "fingerprint",
                                                   "last_seq")), "完整验证与实测语义不符")
            for field in ("inject", "restore", "replay", "subscribe"):
                meter = r[field]
                active = field != "restore" or mode == "resume"
                check(all(type(meter[k]) is int and meter[k] >= 0
                          for k in ("Bytes", "NS", "Scans", "Commands", "Tail"))
                      and meter["Bytes"] >= meter["Tail"] + meter["Commands"]
                      and (meter["Bytes"] > 0) == (meter["NS"] > 0) == active, "读取或耗时计数异常")
            check((r["inject"]["Tail"] > 0) == (version != "full"), "完整校验对照未生效")
            if version == "old":
                scans = {"read": 10*n, "resume": 3*(n-1)}.get(mode, 0)
                check(combined(r, "Scans") == scans, "旧版全扫描次数不符")
                if mode == "plain":
                    check(r["subscribe"]["Scans"] == [8, 15, 29][i] and
                          r["subscribe"]["Bytes"] == r["jsonl_bytes"] * r["subscribe"]["Scans"],
                          "旧版订阅基线未覆盖整个日志")


def evaluate(pairs, full):
    check(len(pairs) >= 3, "至少三组对照")
    validate(full, "full", full)
    for pair in pairs:
        for key in ("old", "new"):
            validate(pair[key], key, full)

    results = {}

    def metric(mode, name, value, ratio=None, addition=0, maximum=None):
        def stats(version):
            def measure(record):
                return record["rss"] if name == "rss" else value(record["rows"][-1])
            return (median if ratio else max)(measure(pair[version][mode]) for pair in pairs)
        a, b = stats("old"), stats("new")
        limit = a * ratio + addition if ratio else maximum
        results[mode + "." + name] = dict(old=a, new=b, limit=limit, passed=b <= limit)

    for mode in MODES:
        ratio = {"read": .20, "resume": .75}.get(mode, 1.10)
        metric(mode, "bytes", lambda r: combined(r, "Bytes"), ratio, 65536 if ratio > 1 else 0)
        metric(mode, "ns", lambda r: combined(r, "NS"), 1.10)
        metric(mode, "rss", None, 1.25)
    for mode, cap in (("read", 32), ("resume", 62)):
        metric(mode, "scans_max", lambda r: combined(r, "Scans"), maximum=cap)
    # 同一订阅的读取上限随它实际追赶到的文件长度变化，逐次核对。
    metric("plain", "subscription_bytes_minus_two_files_max",
           lambda r: r["subscribe"]["Bytes"] - 2*r["jsonl_bytes"], maximum=65536)
    metric("plain", "subscription_scans_max", lambda r: r["subscribe"]["Scans"], maximum=2)
    metric("plain", "subscription_ns", lambda r: r["subscribe"]["NS"], 1.10)
    return results


def validate_observations(records):
    check(set(records) == {"warm", "cold", "references"}, "缺少容量观察")
    for key, record in records.items():
        check(record["rss"] > 0 and len(record["rows"]) == 1, "缺少容量进程数据")
        row = record["rows"][0]
        check(row["mode"] == key, "容量模式不符")
        if key == "references":
            check(row["iterations"] == 100 and all(row["ns"][k] > 0 for k in ("1", "128", "129", "256")),
                  "未测引用索引之外的定位")
        else:
            check(row["sessions"] == 32 and row["read_bytes"] >= row["index_bytes"] > 0 and row["ns"] > 0,
                  "多会话命令索引计数异常")


def observations(tmp, env):
    binary = tmp/"capacity"
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-o", binary, "scripts/testdata/capacity.go"],
                   cwd=tmp/"new", env=env, check=True)
    # 先写多会话，再在同一目录的新进程中启动，无需模型或外部存储。
    rows = {k: execute(binary, env, k, tmp/"sessions") for k in ("warm", "cold", "references")}
    validate_observations(rows)
    return rows


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pairs", type=int, default=3)
    ap.add_argument("--baseline-only", action="store_true", help="在优化前只采集重复基线")
    args = ap.parse_args()
    check(args.pairs >= 3, "至少三组对照")

    def git(*cmd):
        return subprocess.check_output(["git", *cmd], cwd=ROOT, text=True).strip()

    with tempfile.TemporaryDirectory(prefix="reads-") as d:
        tmp, env = Path(d), environment(d)
        old = build(tmp, env, OLD, "old")
        if args.baseline_only:
            print(json.dumps(dict(**metadata(env), program=digest(old),
                                  runs=[run(old, env) for _ in range(args.pairs)]), indent=2))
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
        capacity = observations(tmp, env)
        check(commit == git("rev-parse", "HEAD") and not git("status", "--porcelain"), "候选变化")
        print(json.dumps(dict(**metadata(env), source_commit=commit, checks=checks, pairs=pairs, full=full,
                              observations=capacity, capacity_sha256=digest(tmp/"new/scripts/testdata/capacity.go"),
                              runner_sha256=digest(Path(__file__)), programs={k:digest(v) for k,v in progs.items()}),
                         indent=2))
        return int(not all(r["passed"] for r in checks.values()))


if __name__ == "__main__":
    sys.exit(main())
