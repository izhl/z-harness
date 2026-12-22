"""运行完整测试，拒绝跳过、遗漏、重复或仍位于根包的场景。"""
import argparse
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
PREFIX = "github.com/izhl/z-harness/"


def check_tests(output):
    started, seen, finished = set(), set(), set()
    for line in output.splitlines():
        row = json.loads(line)
        name, action = row.get("Test"), row["Action"]
        if action in ("fail", "build-fail") or (name and action == "skip"):
            raise RuntimeError(f"失败或跳过 {row}")
        if action not in ("run", "pass"):
            continue
        package = row["Package"]
        if not name:
            if package in finished or action != "pass":
                raise RuntimeError(f"包状态异常 {package}")
            finished.add(package)
            continue
        case = package.removeprefix(PREFIX) + ":" + name
        if not package.startswith(PREFIX) or case in seen or package in finished:
            raise RuntimeError(f"测试位置不符或重复 {case}")
        if action == "run":
            if case in started:
                raise RuntimeError(f"重复启动 {case}")
            started.add(case)
            continue
        if case not in started:
            raise RuntimeError(f"缺少启动记录 {case}")
        seen.add(case)
    required = (ROOT / "scripts/testdata/required.txt").read_text().splitlines()
    incomplete = {PREFIX + case.split(":")[0] for case in seen} - finished
    missing = set(required) - seen
    unexpected = seen - set(required)
    if not required or len(set(required)) != len(required) or missing or unexpected or incomplete or started != seen:
        raise RuntimeError(f"清单异常、缺少场景 {sorted(missing)}、未登记 {sorted(unexpected)} 或包未完成 {sorted(incomplete)}")
    return seen


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--race", action="store_true")
    race = parser.parse_args().race
    cmd = ["go", "test", "-mod=readonly", "-json", "-count=1"]
    run = subprocess.run(cmd + (["-race"] if race else []) + ["./..."], cwd=ROOT,
                         text=True, stdout=subprocess.PIPE)
    if run.returncode:
        sys.stderr.write(run.stdout)
        run.check_returncode()
    print(f"通过 {len(check_tests(run.stdout))} 个测试及子场景")
