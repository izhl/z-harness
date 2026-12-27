#!/usr/bin/env python3
"""从独立 Git 工作树或干净的源码归档验证编译、回放和跨模块嵌入。"""

import argparse
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import zipfile
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

sys.dont_write_bytecode = True
from verify_processes import (
    ANSWER, execute, fingerprint, local_model, reject_downgrade, verify_fork, verify_processes, verify_queue,
)


ROOT = Path(__file__).resolve().parents[1]
MODULE = "github.com/izhl/z-harness"
VERSION = "v0.0.0"
CONSUMER = "example.org/consumer"
BEFORE_LIVE = "2db39cdac5bf2c2a479be9cc5db65d09b451b900"
BEFORE_GOAL = "a544f3dedfe1b7539776ae5e749c832977ea6496"
BASELINES = {BEFORE_LIVE: "PR 12 前", BEFORE_GOAL: "PR 22 合并后"}


def check(condition, reason):
    if not condition:
        raise SystemExit(reason)


def environment(base):
    """只继承查找工具所需的路径与可选编译缓存，隔离 Go 配置及模块缓存。"""
    for name in ("home", "tmp", "modules"):
        (base / name).mkdir(parents=True)
    return {
        "PATH": os.environ["PATH"],
        "HOME": str(base / "home"),
        "TMPDIR": str(base / "tmp"),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_NO_LAZY_FETCH": "1",
        "GOENV": "off",
        "GOAUTH": "off",
        "GOWORK": "off",
        "GOTOOLCHAIN": "local",
        "GOPROXY": "off",
        "GOVCS": "*:off",
        "GOSUMDB": "off",
        "GOPATH": str(base / "gopath"),
        "GOMODCACHE": str(base / "modules"),
        "GOCACHE": os.environ.get("GOCACHE") or str(base.parent / "build"),
        "GOFLAGS": "-modcacherw",
        "CGO_ENABLED": "0",
    }


def run(directory, env, *args, capture=False):
    result = subprocess.run(
        args, cwd=directory, env=env, check=True, timeout=300,
        stdout=subprocess.PIPE if capture else None,
    )
    if capture:
        return result.stdout.decode("utf-8")


def manifest_paths(env, archive):
    if archive:
        check(not os.path.lexists(ROOT / ".git"), "--archive 仅适用于没有 .git 的干净源码目录")
        paths = []
        for entry in ROOT.rglob("*"):
            check(not entry.is_symlink(), f"归档不能包含符号链接 {entry.name!r}")
            if not entry.is_dir():
                paths.append(entry.relative_to(ROOT).as_posix())
        return sorted(paths)
    root = run(ROOT, env, "git", "rev-parse", "--show-toplevel", capture=True)
    check(Path(root.strip()).resolve() == ROOT, "请在独立 Git 仓库内验证")
    for name in ("go.work", "go.work.sum"):
        check(not os.path.lexists(ROOT / name), f"发现工作区文件 {name}")
    manifest = run(ROOT, env, "git", "ls-files", "-z", "--cached", "--others",
                   "--exclude-standard", capture=True)
    return sorted(set(manifest.split("\0")) - {""})


def git_archive(target, env, revision):
    """只使用指定提交，拒绝子模块、软链接及被 export-ignore 隐去的文件。"""
    commit = run(ROOT, env, "git", "rev-parse", "--verify", "--end-of-options",
                 revision + "^{commit}", capture=True).strip()
    epoch = run(ROOT, env, "git", "show", "-s", "--format=%ct", commit, capture=True)
    stamp = datetime.fromtimestamp(int(epoch), timezone.utc)
    version = f"v0.0.0-{stamp:%Y%m%d%H%M%S}-{commit[:12]}"
    manifest = run(ROOT, env, "git", "ls-tree", "-rz", commit, capture=True)
    expected = {}
    for item in manifest.split("\0"):
        if item:
            metadata, name = item.split("\t", 1)
            check(metadata.startswith(("100644 blob ", "100755 blob ")), f"非普通文件 {name!r}")
            expected[name] = metadata.split()[2]
    path = target.with_suffix(".zip")
    run(ROOT, env, "git", "archive", "--format=zip", "-o", str(path), commit)
    with zipfile.ZipFile(path) as archive:
        members = [entry for entry in archive.infolist() if not entry.is_dir()]
        check({entry.filename for entry in members} == set(expected) and len(members) == len(expected),
              "归档和提交文件清单不一致")
        for entry in members:
            check(not stat.S_ISLNK(entry.external_attr >> 16), "归档中存在符号链接")
            name = entry.filename
            check(not Path(name).is_absolute() and ".." not in Path(name).parts, "归档中存在越界路径")
            output = target / name
            output.parent.mkdir(parents=True, exist_ok=True)
            data = archive.read(entry)
            # 比较 Git blob 标识，拒绝归档过滤器对提交正文的静默改写。
            algorithm = "sha1" if len(expected[name]) == 40 else "sha256"
            blob = hashlib.new(algorithm, f"blob {len(data)}\0".encode() + data)
            check(blob.hexdigest() == expected[name], f"归档内容与提交不符 {name!r}")
            output.write_bytes(data)
            if entry.external_attr >> 16 & stat.S_IXUSR:
                output.chmod(0o755)
    print(f"Git 归档 {commit} → {version}", flush=True)
    return sorted(expected), version, stamp.isoformat().replace("+00:00", "Z")


def extract(source, env, archive=False, commit=None):
    if commit:
        paths, version, timestamp = git_archive(source, env, commit)
    else:
        paths = manifest_paths(env, archive)
        version, timestamp = VERSION, "2000-01-01T00:00:00Z"
    check({"go.mod", "LICENSE", "harness.go"} <= set(paths), "缺少模块、许可或根包")
    for name in paths:
        path = Path(name)
        check(not path.is_absolute() and ".." not in path.parts and "\\" not in name,
              f"非法相对路径 {name!r}")
        check(not {".git", ".gitmodules", "vendor", "go.work", "go.work.sum"}.intersection(path.parts),
              f"不允许嵌套仓库、依赖副本或工作区 {name!r}")
        check(path.name != "go.mod" or name == "go.mod", f"不允许嵌套模块 {name!r}")
        check(".z-harness" not in path.parts and not path.name.startswith(".env")
              and path.suffix not in (".key", ".epoch", ".jsonl", ".pem"),
              f"源码包含本地状态或疑似凭据 {name!r}")
        src = (source if commit else ROOT) / path
        check(src.is_file() and src.resolve() == src, f"拒绝符号链接或非普通文件 {name!r}")
        if not commit:
            dst = source / path
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(src, dst)
    spec = json.loads(run(source, env, "go", "mod", "edit", "-json", capture=True))
    check(spec["Module"]["Path"] == MODULE, "模块路径已变更")
    for key in ("Require", "Replace", "Exclude", "Tool", "Toolchain"):
        check(not spec.get(key), f"go.mod 含意外指令 {key}")
    hashes = fingerprint(source)
    digest = hashlib.sha256()
    seen = set()
    for name in sorted(paths, key=lambda s: s.encode("utf-8")):
        normalized = unicodedata.normalize("NFC", name).casefold()
        check(normalized not in seen and not any(ord(ch) < 32 or ord(ch) == 127 for ch in name),
              f"路径冲突或包含控制字符 {name!r}")
        seen.add(normalized)
        mode = "100755" if (source / name).stat().st_mode & 0o111 else "100644"
        digest.update(f"{mode} {hashes[Path(name)].hex()} {name}\n".encode("utf-8"))
    print(f"已提取 {len(paths)} 个文件，模块为 {MODULE}，清单 SHA-256 {digest.hexdigest()}", flush=True)
    return paths, spec["Go"], version, timestamp


def verify_dependencies(directory, env, version=None):
    modules = run(directory, env, "go", "list", "-mod=readonly", "-m", "all", capture=True)
    want = {CONSUMER, f"{MODULE} {version}"} if version else {MODULE}
    check(set(modules.splitlines()) == want, f"模块图不符\n{modules}")
    template = "{{if not .Standard}}{{.Module.Path}}{{end}}"
    deps = run(directory, env, "go", "list", "-deps", "-test", "-f", template, "./...", capture=True)
    allowed = {MODULE, CONSUMER} if version else {MODULE}
    check(set(deps.splitlines()) == allowed, f"非标准库依赖集合异常 {set(deps.splitlines())}")
    if version:
        imports = "{{range .Imports}}{{println .}}{{end}}" \
                  "{{range .TestImports}}{{println .}}{{end}}" \
                  "{{range .XTestImports}}{{println .}}{{end}}"
        direct = run(directory, env, "go", "list", "-mod=readonly", "-f", imports, "./...", capture=True)
        packages = {path for path in direct.splitlines() if path == MODULE or path.startswith(MODULE + "/")}
        check(packages == {MODULE, MODULE + "/api", MODULE + "/api/ports"},
              f"消费方应仅导入三个公开包，实际为 {packages}")
        actual = json.loads(run(directory, env, "go", "list", "-mod=readonly", "-m", "-json", MODULE, capture=True))
        expected = Path(env["GOMODCACHE"]) / f"{MODULE}@{version}"
        check(not actual.get("Replace") and actual["Version"] == version and
              actual["Path"] == MODULE and Path(actual["Dir"]).resolve() == expected,
              "实际解析目录或版本不匹配")
        run(directory, env, "go", "mod", "verify")
        return actual["Sum"]
    else:
        template = "{{if not .Standard}}{{.ImportPath}}{{end}}"
        public = run(directory, env, "go", "list", "-deps", "-f", template, "./api/...", capture=True)
        check(set(public.splitlines()) == {MODULE + "/api", MODULE + "/api/ports"},
              f"公开接口跨越依赖边界\n{public}")


def make_proxy(proxy, source, paths, version, timestamp):
    # 仅在临时 file:// 代理中发布归档，不生成 Git 标签。
    versions = proxy / MODULE / "@v"
    versions.mkdir(parents=True)
    (versions / "list").write_text(version + "\n", encoding="utf-8")
    info = {"Version": version, "Time": timestamp}
    (versions / f"{version}.info").write_text(json.dumps(info), encoding="utf-8")
    shutil.copyfile(source / "go.mod", versions / f"{version}.mod")
    with zipfile.ZipFile(versions / f"{version}.zip", "w") as archive:
        for name in paths:
            archive.write(source / name, f"{MODULE}@{version}/{name}")


def verify_consumer(tmp, proxy, source, go_version, version, *, lifecycle=False, probes=()):
    env = environment(tmp / "client")
    # 只复用标准 Go 编译缓存，各消费方模块缓存、工作区和 HOME 仍完全隔离。
    if not os.environ.get("GOCACHE"):
        env["GOCACHE"] = str(tmp.parent / "build")
    client = tmp / "consumer"
    shutil.copytree(source / "examples" / "embed", client)
    mod = f"module {CONSUMER}\n\ngo {go_version}\n\nrequire {MODULE} {version}\n"
    (client / "go.mod").write_text(mod, encoding="utf-8")
    run(client, dict(env, GOPROXY=proxy.as_uri()), "go", "mod", "download", MODULE)
    digest = verify_dependencies(client, env, version)

    def build(name, target):
        binary = tmp / name
        run(client, env, "go", "build", "-mod=readonly", "-o", binary, target)
        metadata = run(client, env, "go", "version", "-m", binary, capture=True)
        check(f"\tdep\t{MODULE}\t{version}\t{digest}" in metadata and "\t=>" not in metadata,
              f"{name} 制品内的版本证据不符")
        return binary

    binary = build("embed", ".")
    print(f"{tmp.name} 选中 {MODULE}@{version}", flush=True)
    run(client, env, binary)
    run(client, env, "go", "test", "-mod=readonly", "-count=1", "./...")
    for probe in probes:
        build(f"{probe.stem}-probe", probe)
    if lifecycle:
        if (client / "history_test.go").is_file():
            # 把合成日志保留到旧程序拒写验证结束。旧消费程序仍按原始源码编译。
            run(client, env, "go", "test", "-mod=readonly", "-v", "-count=1",
                "-run=^TestExternalHistory$", ".", "-args", "-history-dir", tmp / "history")
            check((tmp / "history" / "data").is_dir(), "未生成上下文兼容样例")
        if not (client / "process").is_dir():
            # 旧提交没有附带跨进程探针。仅在独立应用内补入核验程序，不修改候选模块。
            verifier = ROOT / "examples" / "embed" / "process" / "main.go"
            check(verifier.is_file() and verifier.resolve() == verifier, "缺少独立进程探针")
            (client / "process").mkdir()
            shutil.copyfile(verifier, client / "process" / "main.go")
            print("旧提交使用校验器附带的外部进程探针", flush=True)
        probe = build("process", "./process")
        verify_processes(tmp, env, probe, cli=False)
        if (client / "process/queue.go").is_file():
            verify_queue(tmp / "pending", env, probe)
            run(client, env, "go", "test", "-mod=readonly", "-v", "-count=1",
                "-run=^TestExternalQueue$", ".")
        if (client / "settlement_test.go").is_file():
            verify_queue(tmp / "refused", env, probe, "reject")
            run(client, env, "go", "test", "-mod=readonly", "-v", "-count=1",
                "-run=^TestExternal(Receipt|Settlement)$", ".")
            print("外部消费方独立回执、HTTP 拒绝及截断结算通过", flush=True)
            if "type measured struct" in (client / "process/queue.go").read_text():
                for mode in ("drift", "unavailable"):
                    verify_queue(tmp / mode, env, probe, mode)
    check((client / "go.mod").read_text(encoding="utf-8") == mod, "消费方模块声明发生变化")
    if not lifecycle:
        original = fingerprint(source / "examples/embed")
        actual = fingerprint(client)
        check(all(actual.get(path) == digest for path, digest in original.items())
              and set(actual) == set(original) | {Path("go.mod"), Path("go.sum")},
              "升级改变了旧消费者源码")


def verify_bad_batch(tmp, env, root, previous, binary):
    """只破坏旧制品合成日志副本的批尾摘要，两个读者均不得修复或追加。"""
    damaged = tmp / "bad-batch"
    shutil.copytree(root, damaged)
    log, = damaged.rglob("*.jsonl")
    lines = log.read_bytes().splitlines(keepends=True)
    tail = json.loads(lines[-1])
    check(tail["t"] == "commit" and tail["hash"], "缺少旧版批尾")
    digest = tail["hash"].encode()
    replacement = (b"0" if digest[:1] != b"0" else b"1") + digest[1:]
    lines[-1] = lines[-1].replace(digest, replacement, 1)
    log.write_bytes(b"".join(lines))
    before = fingerprint(damaged)
    for reader in (previous, binary):
        for verb in ("replay", "resume"):
            args = [reader, verb, "--dir", damaged, "--session", "history"]
            if verb == "resume":
                args.extend(["--offline", "--command", "unexpected", "--prompt", "unexpected"])
            execute(args, tmp, env, None, failure="invalid session log")
            check(fingerprint(damaged) == before, "损坏日志被改写")
    print("新旧程序均拒绝回放和续写批尾摘要损坏的旧日志，文件不变", flush=True)


def verify_goal_refusal(tmp, env, previous, binary):
    """新制品写入有效 Goal，旧制品须在识别必需事件时停止。"""
    root, work = tmp / "goal-state", tmp / "goal-work"
    root.mkdir()
    work.mkdir()
    flags = ["--dir", root, "--workspace", work, "--session", "goal", "--goal", "--require", "read:item"]
    with local_model(False) as (endpoint, _, requests):
        cmd = [binary, "code", *flags, "--stream", "--endpoint", endpoint, "--model", "local", "--prompt", "inspect"]
        result = subprocess.run(cmd, cwd=tmp, env=env, capture_output=True, timeout=25)
        check(result.returncode == 1 and json.loads(result.stdout)["completion"]["reason"] == "no_progress",
              "缺少预期的目标判定")
        view = execute([binary, "replay", *flags], tmp, env, None)
        check(view["task"]["goal"]["round"] == 1 and len(requests) == 1, "新制品未能回放目标")
        before = fingerprint(root)
        execute([previous, "replay", "--dir", root, "--session", "goal"], tmp, env,
                None, failure="unsupported session event")
        check(fingerprint(root) == before, "旧版回放改变了目标日志")
        reject_downgrade(root, env, previous, "goal", "goal/configured")
        check(len(requests) == 1, "拒绝降级时出现额外请求")


def verify_summary_upgrade(tmp, env, previous, binary):
    """还原旧版选择偏差，但新请求必须按原消息重新采样。"""
    root, work = tmp / "summary-state", tmp / "summary-work"
    root.mkdir()
    work.mkdir()
    source = json.dumps({"revision": "old", "content": "x" * 5000, "todo": "pending hinge"}, indent=2)
    flags = ["--dir", root, "--session", "summary"]
    with local_model(False, first_answer=source) as (endpoint, _, requests):
        args = ["code", *flags, "--workspace", work, "--stream", "--endpoint", endpoint, "--model", "local",
                "--auto-compact", "--context-tokens", "1100"]
        for i in range(3):
            report = execute([previous, *args, "--action", "resume" if i else "start", "--prompt", str(i)], tmp, env, None)
        check(report["compact"]["policy"] == "local-summary/v1" and len(requests) == 3 and
              b"reported_revision" in requests[-1][2] and b"pending hinge" not in requests[-1][2],
              "未命中旧版摘要")
        before = fingerprint(root)
        old = execute([previous, "replay", *flags], tmp, env, None)
        check(execute([binary, "replay", *flags], tmp, env, None) == old and before == fingerprint(root),
              "旧版摘要无法等价重建")
        report = execute([binary, *args, "--action", "resume", "--prompt", "new"], tmp, env, None)
        updated = execute([binary, "replay", *flags], tmp, env, None)
        check(report["compact"]["policy"] == "local-summary/v2" and len(requests) == 4 and
              b"reported_revision" not in requests[-1][2] and b"pending hinge" in requests[-1][2] and
              updated["messages"][:-2] == old["messages"] and any(m.get("content") == source for m in old["messages"]),
              "升级后未按原始消息重建新摘要")
    print("旧版 v1 摘要只读等价回放，续写使用 v2 并保留原始消息", flush=True)


def verify_summary_rollback(tmp, env, previous, binary, *, stream, enabled):
    """短会话从未选中摘要组，旧读者仍须识别新请求的策略边界。"""
    scene = ("SSE" if stream else "JSON") + ("-auto" if enabled else "-off")
    root, work = tmp / (scene + "-state"), tmp / (scene + "-work")
    root.mkdir()
    work.mkdir()
    flags = ["--dir", root, "--session", "short"]
    replay = ["replay", *flags]
    with local_model(False, stream=stream) as (endpoint, _, requests):
        args = ["code", *flags, "--workspace", work, "--endpoint", endpoint, "--model", "local"]
        if stream:
            args.append("--stream")
        if enabled:
            args.append("--auto-compact")

        def unchanged(command, failure=None):
            before, count = fingerprint(root), len(requests)
            result = execute(command, tmp, env, None, failure=failure)
            check(before and before == fingerprint(root) and len(requests) == count,
                  f"{scene} {command[1]} 回放或拒绝时改动文件或发起请求")
            return result

        def write(writer, command, prompt, count, policy=None):
            report = execute([writer, *command, prompt], tmp, env, None)
            check(report["status"] == "completed" and len(requests) == count, f"{scene} 写入或请求次数异常")
            path, accept, wire = requests[-1]
            request = json.loads(wire)
            expected = "text/event-stream" if stream else "application/json"
            check(path == "/v1/chat/completions" and accept == expected and request["stream"] is stream and
                  request["messages"][-1] == {"role": "user", "content": prompt},
                  f"{scene} 请求模式或提示不符")
            view = unchanged([writer, *replay])
            check(view["status"] == "completed" and len(view["receipts"]) == count and
                  view["messages"][-2]["content"] == prompt and view["messages"][-1]["content"] == ANSWER,
                  f"{scene} 续写内容或收执不符")
            context = view.get("context", {})
            if enabled:
                compact = report["compact"]
                check(compact == context["auto"] and compact["policy"] == policy and
                      compact.get("groups", []) == [] and compact["before_bytes"] == compact["wire_bytes"] == len(wire),
                      f"{scene} 短请求未记录 {policy} 或选中了摘要组")
            else:
                check("compact" not in report and "auto" not in context, f"{scene} 意外开启了自动摘要")
            return view

        start = [*args, "--action", "start", "--prompt"]
        resume = [*args, "--action", "resume", "--prompt"]
        original = write(previous, start, "first", 1, "local-summary/v1")
        check(unchanged([binary, *replay]) == original, f"{scene} 新读者未原样重建旧请求")
        updated = write(binary, resume, "second", 2, "local-summary/v2")
        check(updated["messages"][:-2] == original["messages"], f"{scene} 续写改变了原始消息")
        if enabled:
            for command in (replay, [*resume, "third"]):
                unchanged([previous, *command], failure="needs_manual_repair\ninvalid session log")
            check(unchanged([binary, *replay]) == updated, f"{scene} 拒绝降级后新版回放不一致")
        else:
            check(unchanged([previous, *replay]) == updated, f"{scene} 旧读者无法重建续写")
            final = write(previous, resume, "third", 3)
            check(unchanged([binary, *replay]) == final, f"{scene} 新版无法重建旧版续写")
    print(f"{scene} 短会话升级及降级检查通过，共 {len(requests)} 次请求", flush=True)


def verify_old_log(tmp, env, old, binary, revision):
    """由旧制品写入真实日志。候选只读回放后，沿原会话继续输入。"""
    previous = tmp / "old-harness"
    run(old, env, "go", "build", "-mod=readonly", "-o", previous, "./cmd/harness")
    root = tmp / "old-state"
    flags = ["--dir", root, "--session", "history"]
    run(tmp, env, previous, "run", *flags, "--offline", "--command", "before",
        "--prompt", "before", capture=True)
    before = fingerprint(root)
    original = json.loads(run(tmp, env, previous, "replay", *flags, capture=True))
    current = json.loads(run(tmp, env, binary, "replay", *flags, capture=True))
    check(before == fingerprint(root) and all(current[k] == original[k] for k in original),
          "候选未能只读重建旧会话")
    if revision in BASELINES:
        verify_bad_batch(tmp, env, root, previous, binary)
    run(tmp, env, binary, "resume", *flags, "--offline", "--command", "after",
        "--prompt", "after", capture=True)
    view = json.loads(run(tmp, env, binary, "replay", *flags, capture=True))
    check(view["receipts"]["before"] == original["receipts"]["before"] and
          view["receipts"]["after"]["output"] == "after", "升级后续写丢失收执")
    print("旧制品真实加密日志的只读回放与续写通过", flush=True)
    if revision in BASELINES:
        check(not {"task", "task_history", "past_tasks", "past_goals", "correction"}.intersection(view)
              and "auto" not in view.get("context", {}) and len(view["messages"]) == 4 and
              execute([previous, "replay", *flags], tmp, env, None) == view,
              "普通旧会话被隐式升级或旧读者无法重建续写")
        verify_goal_refusal(tmp, env, previous, binary)
    if revision == BEFORE_GOAL:
        verify_summary_upgrade(tmp, env, previous, binary)
        for stream in (False, True):
            for enabled in (False, True):
                verify_summary_rollback(tmp, env, previous, binary, stream=stream, enabled=enabled)
    if revision == BEFORE_GOAL or (old / "cmd/harness/task.go").is_file():
        verify_task_upgrade(tmp, env, previous, binary)
    return previous


def verify_task_upgrade(tmp, env, previous, binary):
    """用未启用目标轮次的两次自然结束验证旧任务摘要、补问和回执。"""
    root, work = tmp / "checked-state", tmp / "checked-work"
    root.mkdir()
    work.mkdir()
    flags = ["--dir", root, "--workspace", work, "--session", "task", "--require", "read:item"]
    with local_model(False) as (endpoint, _, requests):
        def incomplete(cli, *extra):
            cmd = [cli, "code", *flags, "--stream", "--endpoint", endpoint, "--model", "local",
                   "--prompt", "inspect", *extra]
            result = subprocess.run(cmd, cwd=tmp, env=env, capture_output=True, timeout=25)
            check(result.returncode == 1 and json.loads(result.stdout)["completion"]["reason"] == "no_progress",
                  "未读取文件的任务应在补问后停止")

        incomplete(previous)
        before = fingerprint(root)
        original = execute([previous, "replay", *flags], tmp, env, None)
        current = execute([binary, "replay", *flags], tmp, env, None)
        # 保持原有全量等价断言。只允许新读者增加明确核验的结果范围。
        if "scope" not in original["completion"]:
            c = current["completion"]
            first = {"task_number": 1, "history_end": 2, "status": "blocked", "reason": "no_progress"}
            check(c.pop("scope") == "latest_task" and c.pop("task_number") == 1 and
                  c.pop("first_task") == first and c.pop("tasks") == [first], "旧任务范围不符")
        check(original == current and len(requests) == 2 and fingerprint(root) == before,
              "升级改变了旧任务或触发了派发")
        incomplete(binary, "--action", "resume")
        updated = execute([binary, "replay", *flags], tmp, env, None)
        check(len(requests) == 4 and len(updated["task_history"]) == 4 and
              "goal" not in updated["task"] and "past_goals" not in updated and
              updated["completion"]["task_number"] == 2 and updated["completion"]["tasks"][1]["history_end"] == 4 and
              updated["task_history"][:2] == original["task_history"] and
              all(updated["receipts"][k] == v for k, v in original["receipts"].items()),
              "升级后续写改变了普通补问或旧收执")
    print("旧版任务检查回放、补问和续写通过", flush=True)


def verify_history(tmp, env, name, count, prefix=""):
    """同一外部程序链接两版内核。旧版写入，候选先只读重放，再校验追加前缀不变。"""
    older = tmp / "baseline" / f"{name}-probe"
    newer = tmp / "upgrade" / f"{name}-probe"
    root = tmp / f"old-{name}"

    def probe(binary, action, directory, *args):
        return json.loads(run(tmp, env, binary, prefix + action, directory, *args, capture=True))

    original = probe(older, "record", root)
    check(isinstance(original, list) and len(original) == count, "旧版会话不完整")
    child = original[1]["session_id"]
    before = fingerprint(root)
    check(probe(newer, "replay", root, child) == original and before == fingerprint(root),
          "候选没有只读还原旧版会话视图")
    logs = {p: p.read_bytes() for p in root.rglob("*.jsonl")}
    check(len(logs) == count, "旧版会话日志不完整")
    updated = probe(newer, "resume", root, child)
    check(isinstance(updated, list) and len(updated) == count, "缺少升级后的会话")
    check(all(p.stat().st_size > len(prefix) and p.read_bytes().startswith(prefix)
              for p, prefix in logs.items()), "续写未追加或改动旧日志前缀")
    for initial, view in zip(original, updated):
        command = "new-" + initial["session_id"]
        prior = initial["messages"] or []
        check(view["session_id"] == initial["session_id"] and view["status"] == "completed" and
              len(view["messages"]) == len(prior) + 2 and view["messages"][:-2] == prior and
              view["receipts"][command]["output"] == "continued" and
              all(view["receipts"][k] == v for k, v in initial["receipts"].items()),
              "续写改变了既有消息或收执")


def verify_rejections(tmp, env, previous):
    verify_history(tmp, env, "rejections", 3)
    print("旧制品预算拒绝、既有接纳与分叉、超限缺测证据重放及续写通过", flush=True)
    root = tmp / "new-rejections"
    run(tmp, env, tmp / "upgrade/rejections-probe", "window", root)
    before = fingerprint(root)
    execute([previous, "replay", "--dir", root, "--session", "window"], root, env,
            None, failure="invalid session log")
    check(before == fingerprint(root), "旧程序只读失败后改变了文件")
    print("旧制品遇到新版拒绝证据日志只读回放失败，退出码 1，文件不变，invalid session log", flush=True)
    reject_downgrade(root, env, previous, "window", "新版拒绝证据", "invalid session log")


def verify_invalid(tmp, env, binary):
    root = tmp / "inconsistent"
    root.mkdir()
    probe = tmp / "baseline/inconsistent-probe"
    stop = subprocess.run([probe, "crash", root], cwd=root, env=env, timeout=30)
    check(stop.returncode == 77, "旧版派发断点未命中")
    run(root, env, probe, "recover", root)
    before = fingerprint(root)
    for action in ("replay", "resume"):
        args = [binary, action, "--dir", root, "--session", "invalid"]
        if action == "resume":
            args += ["--offline", "--command", "unexpected", "--prompt", "unexpected"]
        execute(args, root, env, None, failure="needs_manual_repair")
        check(fingerprint(root) == before, "诊断改变了旧版异常日志")
    print("旧制品矛盾恢复日志回放及续写均拒绝，退出码 1，文件不变，needs_manual_repair", flush=True)


def verify_decisions(tmp, env, previous):
    with local_model(False, metering=True, invalid_calls=True) as (endpoint, _, requests):
        verify_history(tmp, dict(env, METERING_ENDPOINT=endpoint), "metering", 2)
        check(len(requests) == 4, "旧账回放、追加请求次数不符")
    print("旧制品非法参数两笔各估扣 99，候选回放不改账，分别续写实扣 14", flush=True)
    root = tmp / "old-proposal"
    newer = tmp / "upgrade/history-probe"
    original = json.loads(run(tmp, env, tmp / "baseline/history-probe", "old-rejection", root, capture=True))
    before = fingerprint(root)
    check(json.loads(run(tmp, env, newer, "inspect", root, capture=True)) == original
          and fingerprint(root) == before, "旧版已生效摘录被重新裁决")
    log, = root.rglob("*.jsonl")
    prefix = log.read_bytes()
    updated = json.loads(run(tmp, env, newer, "append", root, capture=True))
    check(log.read_bytes().startswith(prefix) and updated["messages"][:-2] == original["messages"]
          and updated["receipts"]["first"] == original["receipts"]["first"]
          and updated["receipts"]["new-history"]["output"] == "continued", "原历史或收执改变")
    print("旧制品提案拒绝后已生效摘录只读重放及续写通过", flush=True)
    root = tmp / "new-proposal"
    run(tmp, env, newer, "new-rejection", root, capture=True)
    reject_downgrade(root, env, previous, "history", "显式提案拒绝")
    reject_downgrade(tmp.parent / "candidate/drift", env, previous, "probe", "计量冲突", "invalid session log")


def verify_retry(tmp, env, previous):
    verify_history(tmp, env, "rejections", 2, "v2-")
    verify_history(tmp, env, "retry", 2)
    root = tmp / "retry-stop"
    probe = tmp / "upgrade/retry-probe"
    original = json.loads(run(tmp, env, probe, "record", root, capture=True))
    for _ in range(2):
        resumed = json.loads(run(tmp, env, probe, "recover", root, capture=True))
        check(len(resumed) == len(original) == 2, "取消日志不完整")
        for view, before in zip(resumed, original):
            check(view["status"] == "canceled" and view["receipts"] == before["receipts"]
                  and view["last_seq"] > before["last_seq"], "取消命令恢复不一致")
        original = resumed
    print("旧制品预检失败、重试取消、批量交接与两次重启重投通过", flush=True)
    for view in original:
        session = view["session_id"]
        before = fingerprint(root)
        execute([previous, "replay", "--dir", root, "--session", session], root, env,
                None, failure="invalid session log")
        check(before == fingerprint(root), "旧程序只读失败后改变了取消日志")
        reject_downgrade(root, env, previous, session, "重试停止", "invalid session log")


def verify_upgrade(tmp, env, revision, proxy, version, binary, child):
    """每条升级路径分别使用全新文件代理、模块缓存、消费工程和历史目录。"""
    old, old_proxy = tmp / "old", tmp / "old-proxy"
    old_paths, old_go, old_version, old_time = extract(old, env, commit=revision)
    check(old_version != version, "候选和兼容性基线不能是同一版本")
    make_proxy(old_proxy, old, old_paths, old_version, old_time)
    fixtures = tmp.parent / "source/scripts/testdata"
    probes = []
    preflight = old_version.endswith("-ff65289fbdfa")
    if child and (preflight or old_version.endswith(("-32cf66fed359", "-a7e602a694a2"))):
        probes.append(fixtures / "history.go")
        if preflight or old_version.endswith("-a7e602a694a2"):
            probes.append(fixtures / "rejections.go")
    metering = old_version.endswith("-6dbdf543db93")
    decisions = old_version.endswith("-aa8e4c876b35")
    retry = old_version.endswith("-a63aee906f7e")
    if retry:
        probes.extend([fixtures / "history.go", fixtures / "rejections.go", fixtures / "retry.go"])
    if decisions:
        probes.extend([fixtures / "history.go", fixtures / "metering.go"])
    if metering:
        probes.extend([fixtures / "history.go", fixtures / "rejections.go", fixtures / "metering.go"])
    legacy = [fixtures / "inconsistent.go"] if preflight else []
    verify_consumer(tmp / "baseline", old_proxy, old, old_go, old_version, probes=probes + legacy)
    verify_consumer(tmp / "upgrade", proxy, old, old_go, version, probes=probes)
    previous = verify_old_log(tmp, env, old, binary, revision)
    if probes:
        verify_history(tmp, env, "history", 2)
        print("旧制品分叉、整理、补偿日志只读重放与父子续写通过", flush=True)
        if old_version.endswith("-32cf66fed359"):
            root = tmp / "new-history"
            run(tmp, env, tmp / "upgrade/history-probe", "record", root, capture=True)
            reject_downgrade(root, env, previous, "history", "受控引用", "invalid session log")
        elif decisions:
            verify_decisions(tmp, env, previous)
        elif retry:
            verify_retry(tmp, env, previous)
        elif metering:
            verify_history(tmp, env, "rejections", 2, "v2-")
            root = tmp / "old-variance"
            run(tmp, env, tmp / "baseline/rejections-probe", "reconcile", root)
            before = fingerprint(root)
            for reader in (previous, binary):
                state = execute([reader, "replay", "--dir", root, "--session", "pending"], root, env, None)
                check(state["status"] == "needs_verification" and state["charged_tokens"] == (1 << 20)+1
                      and fingerprint(root) == before, "旧制品已记账的对账差额丢失")
            with local_model(False, metering=True) as (endpoint, _, requests):
                verify_history(tmp, dict(env, METERING_ENDPOINT=endpoint), "metering", 2)
                check(len(requests) == 4, "旧账回放或追加的请求数不符")
            print("旧制品已接纳历史与估扣只读重放及续写通过", flush=True)
        elif preflight:
            verify_invalid(tmp, env, binary)
            verify_history(tmp, env, "rejections", 2, "v2-")
            print("旧制品 v2 预算及报文拒绝重放与续写通过", flush=True)
            root = tmp / "reconcile"
            run(tmp, env, tmp / "upgrade/rejections-probe", "reconcile", root)
            reject_downgrade(root, env, previous, "pending", "待对账")
        else:
            verify_rejections(tmp, env, previous)
    if child and not (old / "examples/embed/history_test.go").is_file():
        reject_downgrade(tmp.parent / "state", env, previous, child, "分叉")
        # df7c914 已在整理事件之前拒绝该版工具历史。不能把它误报为识别了未知事件。
        failure = ("invalid session log" if old_version.endswith("-df7c914f2a65")
                   else "unsupported session event")
        reject_downgrade(tmp.parent / "candidate/history", env, previous, "history", "整理", failure)


def upgrade_paths(env, args):
    if args.archive:
        print("纯源码归档不含 Git 历史，升级验收需另外运行 Git 模式", flush=True)
        return []
    paths = {}
    for ref in [*BASELINES, *args.baseline]:
        try:
            commit = run(ROOT, env, "git", "rev-parse", "--verify", "--end-of-options",
                         ref + "^{commit}", capture=True).strip()
        except subprocess.CalledProcessError:
            raise SystemExit(f"缺少升级基线 {ref}，请提供完整本地历史") from None
        check(ref not in BASELINES or commit == ref, f"基线解析结果不符 {ref}")
        paths[commit] = BASELINES.get(commit, "附加基线")
    for commit, label in paths.items():
        print(f"升级路径 {label} {commit} → 候选", flush=True)
    return list(paths)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--archive", action="store_true", help="在无 Git 元数据的源码归档中运行")
    mode.add_argument("--commit", help="只验证指定 Git 提交的归档，忽略工作树改动")
    parser.add_argument("--baseline", action="append", default=[],
                        help="除 PR 12 前和 PR 22 合并基线外，再验证指定提交，可重复")
    args = parser.parse_args()
    check(not (args.archive and args.baseline), "无 Git 模式不能查找基线")
    with tempfile.TemporaryDirectory(prefix="harness-check-") as directory:
        tmp = Path(directory).resolve()
        env = environment(tmp / "core")
        source, proxy = tmp / "source", tmp / "proxy"
        baselines = upgrade_paths(env, args)
        paths, go_version, version, timestamp = extract(source, env, args.archive, args.commit)
        before = fingerprint(source)
        make_proxy(proxy, source, paths, version, timestamp)
        run(source, env, "go", "version")
        verify_dependencies(source, env)
        run(source, env, "go", "test", "-mod=readonly", "-count=1", "./...")
        binary = tmp / "harness"
        run(source, env, "go", "build", "-mod=readonly", "-o", binary, "./cmd/harness")
        flags = ["--dir", str(tmp / "state"), "--session", "example"]
        receipt = json.loads(run(tmp, env, binary, "demo", "--offline", *flags, capture=True))
        replay = json.loads(run(tmp, env, binary, "replay", *flags, capture=True))
        check(receipt.pop("session_id") == replay["session_id"] == "example" and
              receipt["status"] == replay["status"] == "completed" and
              replay["receipts"][receipt["id"]] == receipt and
              replay["messages"][-1]["content"] == receipt["output"], "回放与原始收执不一致")
        verify_processes(tmp, env, binary, cli=True)
        verify_consumer(tmp / "candidate", proxy, source, go_version, version, lifecycle=True)
        child = None
        if (source / "examples/embed/history_test.go").is_file():
            child = verify_fork(tmp / "state", env, binary, replay)
        for index, revision in enumerate(baselines):
            case = tmp / f"compat-{index}"
            case.mkdir()
            verify_upgrade(case, env, revision, proxy, version, binary, child)
            print(f"升级通过 {BASELINES.get(revision, '附加基线')} {revision} → 候选", flush=True)
        check(before == fingerprint(source), "提取源码在验证期间发生变化")
        print("独立构建、模块依赖、双入口进程恢复和外部嵌入检查通过")


if __name__ == "__main__":
    main()
