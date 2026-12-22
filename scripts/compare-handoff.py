#!/usr/bin/env python3
"""在同档对照活动订阅、一次与连续接管和多来源分支的旧订阅追赶。"""
import argparse
import hashlib
import json
from pathlib import Path
import runpy
from statistics import median
import subprocess
import sys
import tempfile
import uuid
import zipfile

ROOT = Path(__file__).resolve().parents[1]
OLD = "aa8e4c876b35a7b3c178cbff8f7c49e84711af26"
SAMPLE = Path("scripts/testdata/handoff.go")
MODES = ("single8", "single16", "single32", "double8", "double16", "double32", "branch4", "branch8", "branch16")
PHASES = ("active", "quiet", "busy")
growth = runpy.run_path(str(ROOT / "scripts/compare-growth.py"))
check, digest, execute, lib = (growth[k] for k in ("check", "digest", "execute", "lib"))


def build(tmp, env, rev, name):
    dest, archive = tmp/name, tmp/(name + ".zip")
    subprocess.run(["git", "archive", "--format=zip", "-o", archive, rev], cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as z:
        z.extractall(dest)
    (dest/SAMPLE).write_bytes((ROOT/SAMPLE).read_bytes())
    source = growth["SAMPLE"]
    sample = dest/source
    original = (ROOT/source).read_text()
    check(original.count("func main()") == 1, "增长样本入口不唯一")
    sample.write_text(original.replace("func main()", "func growthMain()"))
    growth["instrument"](dest, name == "full")
    binary = tmp/(name + "-handoff")
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-o", binary, source, SAMPLE],
                   env=env, cwd=dest, check=True)
    return binary


def sha(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def sequence(count, baseline):
    for i in range(1, count + 1):
        for mode in MODES:
            yield i, "old", mode
            if not baseline:
                yield i, "new", mode
    if not baseline:
        for mode in MODES:
            yield 1, "full", mode


def validate_samples(report):
    baseline = "runs" in report
    records = report["runs" if baseline else "pairs"]
    programs = {"old": report["program"]} if baseline else report["programs"]
    check(set(programs) == ({"old"} if baseline else {"old", "new", "full"}) and
          len(set(programs.values())) == len(programs) and all(len(x) == 64 for x in programs.values()),
          "程序缺失或混用")
    expected = list(sequence(len(records), baseline))
    check(len(records) >= 3 and len(expected) == len(report["samples"]), "采样次序缺失")
    seen, ids = set(), set()
    for order, (index, side, mode) in enumerate(expected, 1):
        row = report["samples"][order-1]
        data = records[index-1] if baseline else (report["full"] if side == "full" else records[index-1][side])
        raw = data[mode]
        check(len(row["id"]) == 32 and row["id"] not in ids and row == dict(
            id=row["id"], order=order, index=index, side=side, mode=mode, program_sha256=programs[side],
            raw_sha256=sha(raw)), "标识、顺序、程序或原始数据摘要不符")
        # 忽略运行标识、外层标签和单独取得的进程峰值。相同计数可以出现，整组原始输出不能复用。
        body = sha(raw["rows"])
        check(body not in seen, "重复运行记录")
        seen.add(body)
        ids.add(row["id"])


def validate_meter(m, active=True):
    parts = ("Scanned", "PageBytes", "Initial", "Tail", "Prefix", "Commands")
    numeric = parts + ("Bytes", "Opens", "Decoded", "Heap", "NS", "PrefixCalls", "TailCalls",
                       "Scans", "Pages", "Builds", "Alloc")
    check(all(type(m[k]) is int and m[k] >= 0 for k in numeric)
          and sum(m[k] for k in parts) == m["Bytes"]
          and sum((m["Ancestors"] or {}).values()) == m["Prefix"]
          and all((m[k] > 0) == active for k in ("NS", "Heap", "Alloc", "Opens"))
          and all(bool(m[a]) == bool(m[b]) for a, b in (("PrefixCalls", "Prefix"), ("TailCalls", "Tail"),
                                                        ("Scans", "Scanned"), ("Pages", "PageBytes")))
          and (active or not any(m[k] for k in numeric)), "分层计数不符")


def validate(run, version, full):
    check(set(run) == set(MODES), "负载缺失")
    for mode, record in run.items():
        rows = record["rows"]
        check(record["rss"] > 0 and [r["phase"] for r in rows] == list(PHASES), "阶段或峰值缺失")
        n = int(mode[6:])
        single = mode.startswith("single")
        branch = mode.startswith("branch")
        roots, events = n*branch, 19*n + 2 + 2*branch
        for i, r in enumerate(rows):
            released, busy = i > 0, i == 2
            calls = n + 2*roots + (n + roots + branch)*busy
            check(tuple(r[k] for k in ("mode", "turns", "events", "calls", "effects", "receipts", "writes",
                                       "messages")) == (mode, n, events, calls, roots, n + branch + n*busy,
                                                        n*busy, 2*(calls - roots*busy)), "模型、工具或历史异常")
            check(r["charged"] > 0 and r["cost"] == 0 and r["sent_bytes"] > 0
                  and len(r["fingerprint"]) == 64 and len(r["event_digest"]) == 64
                  and r["event_digest"] == rows[0]["event_digest"]
                  and len(r["release_digest"]) == 64*released
                  and (not released or r["release_digest"] == rows[1]["release_digest"])
                  and all(r[k] == full[mode]["rows"][i][k] for k in ("fingerprint", "charged", "sent_bytes"))
                  and (busy or r["fingerprint"] == rows[0]["fingerprint"]), "完整对照语义或释放边界不符")
            mask = (1 << roots) - 1
            check(r["source_seq"] == [22+38*j for j in range(roots)] and r["source_masks"] == [mask]*events
                  and r["checks"] == roots*events and r["release_mask"] == mask*released
                  and r["release_checks"] == roots*released, "逐帧来源或回调次数不符")
            for field in ("inject", "replay", "metric", "extra", "ancestor", "boundary"):
                active = {"extra": busy, "ancestor": busy and branch, "boundary": released}.get(field, True)
                validate_meter(r[field], active)
                if active and field != "boundary":
                    check(r[field]["Bytes"] > 0, "计量缺失")
            leases = r["leases"] or []
            check(len(leases) == (2-single)*released and (not released or leases == rows[1]["leases"])
                  and all(r[k] == rows[0][k] for k in ("inject", "replay")), "接管或准备阶段不符")
            for lease in leases:
                validate_meter(lease["release"])
                validate_meter(lease["restore"])
                check(lease["release"]["Bytes"] == 0 and lease["restore"]["Decoded"] > 0
                      and lease["restore"]["Scans"] > 0, "接管扫描缺失")
            m = r["metric"]
            check(m["Scans"] == 1 and m["Pages"] > 0 and m["Decoded"] > 0, "订阅页缺失")
            if branch:
                check(0 < m["Builds"] <= events and (version != "full" or m["Builds"] == events)
                      and m["PrefixCalls"] > 0 and set(m["Ancestors"]) == {"test"}, "来源计量异常")
            if released:
                count = 1+n*busy*(version == "full" or version == "old" and not single)
                check(m["TailCalls"] == count and m["Tail"] == rows[1]["metric"]["Tail"]*count
                      and m["Tail"] > 0, "未按预期重验旧批尾")


def criteria():
    limits = {}
    for mode in MODES:
        limits[mode+".rss"] = [1.25, 2*1024**2]
        for phase in PHASES:
            key = mode + "." + phase + "."
            branch = mode.startswith("branch")
            target = phase == "busy" and not mode.startswith("single")
            limits[key+"Scans"] = [0, 2]
            limits[key+"NS"] = [1.25, 15_000_000]
            limits[key+"Alloc"] = [1.10, 65536]
            limits[key+"Bytes"] = ([.90 if branch else .30, 0] if target else [1.10, 65536])
            if target:
                limits[key+"Tail"] = limits[key+"TailCalls"] = [.25 if branch else .20, 0]
            if branch:
                limits[key+"Prefix"] = [1.10, 65536]
                limits[key+"PrefixCalls"] = limits[key+"Builds"] = [1, 0]
        # 另计准备、每次释放/接管、新写者及父会话追加、释放边界。不得将成本移出旧订阅。
        limits[mode+".other.Scans"] = [0, 62]
        limits[mode+".other.Bytes"] = [1.10, 65536]
        limits[mode+".other.NS"] = [1.25, 60_000_000]
    return limits


def value(record, phase, field):
    if field == "rss":
        return record["rss"]
    rows = record["rows"]
    if phase != "other":
        return rows[PHASES.index(phase)]["metric"][field]
    row = rows[-1]
    return (sum(row[k][field] for k in ("inject", "replay", "ancestor", "extra"))
            + sum(m[field] for lease in row["leases"] for m in lease.values())
            + sum(r["boundary"][field] for r in rows))


def evaluate(pairs, full):
    check(len(pairs) >= 3, "至少三组对照")
    validate(full, "full", full)
    for pair in pairs:
        for side in ("old", "new"):
            validate(pair[side], side, full)
    results = {}
    for key, (ratio, addition) in criteria().items():
        mode, phase, *rest = key.split(".")
        field = rest[0] if rest else phase
        stat = max if field == "Scans" else median
        a, b = [stat(value(pair[side][mode], phase, field) for pair in pairs) for side in ("old", "new")]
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

    with tempfile.TemporaryDirectory(prefix="handoff-") as d:
        tmp, env = Path(d), lib["environment"](d)
        helpers = ["scripts/compare-" + x + ".py" for x in ("growth", "reads", "scale")]
        report = dict(lib["metadata"](env), baseline=OLD, probe_sha256=digest(ROOT/SAMPLE),
                      growth_sha256=digest(ROOT/growth["SAMPLE"]), runner_sha256=digest(Path(__file__)),
                      helpers={k: digest(ROOT/k) for k in helpers}, criteria_sha256=sha(criteria()), samples=[])
        progs = {"old": build(tmp, env, OLD, "old")}
        if args.baseline_only:
            report.update(program=digest(progs["old"]), runs=[{} for _ in range(args.pairs)])
        else:
            commit = git("rev-parse", "HEAD")
            check(commit != OLD and not git("status", "--porcelain"), "须使用干净候选")
            git("merge-base", "--is-ancestor", OLD, commit)
            progs.update({k: build(tmp, env, commit, k) for k in ("new", "full")})
            report.update(source_commit=commit, programs={k: digest(p) for k, p in progs.items()},
                          pairs=[dict(old={}, new={}) for _ in range(args.pairs)], full={})
        for order, (index, side, mode) in enumerate(sequence(args.pairs, args.baseline_only), 1):
            print(index, side, mode, file=sys.stderr, flush=True)
            data = execute(progs[side], env, mode)
            report["samples"].append(dict(id=uuid.uuid4().hex, order=order, index=index, side=side, mode=mode,
                                          program_sha256=digest(progs[side]), raw_sha256=sha(data)))
            if args.baseline_only:
                report["runs"][index-1][mode] = data
            elif side == "full":
                report["full"][mode] = data
            else:
                report["pairs"][index-1][side][mode] = data
        validate_samples(report)
        if args.baseline_only:
            for run in report["runs"]:
                validate(run, "old", report["runs"][0])
        else:
            report["checks"] = evaluate(report["pairs"], report["full"])
            check(commit == git("rev-parse", "HEAD") and not git("status", "--porcelain"), "候选变化")
        print(json.dumps(report, indent=2))
        return int(not all(r["passed"] for r in report.get("checks", {}).values()))


if __name__ == "__main__":
    sys.exit(main())
