"""在独立临时目录中驱动已编译程序，观察真实 HTTP 请求和持久收执。"""

import hashlib
import json
import os
import signal
import subprocess
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TIMEOUT = 25
INPUT = "local request"
ANSWER = "local answer"


def check(ok, reason):
    if not ok:
        raise RuntimeError(reason)


@contextmanager
def local_model(block, *, metering=False, invalid_calls=False, first_answer=None, stream=True):
    received = threading.Event()
    release = threading.Event()
    requests = []

    class Model(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            requests.append((self.path, self.headers["Accept"], body))
            received.set()
            if metering:
                n = len(requests)
                if invalid_calls and n <= 2:
                    args = "[]" if n == 1 else "{"
                    call = {"type": "function", "id": "c", "function": {"name": "lookup", "arguments": args}}
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(json.dumps({
                        "choices": [{"message": {"role": "assistant", "tool_calls": [call]},
                                     "finish_reason": "tool_calls"}],
                        "usage": {"prompt_tokens": 12, "completion_tokens": 2},
                    }).encode())
                    return
                self.send_response(413 if n == 2 else 200)
                self.end_headers()
                if n != 2:
                    self.wfile.write(json.dumps({
                        "choices": [{"message": {"role": "assistant", "content": "continued"},
                                     "finish_reason": "length" if n == 1 else "stop"}],
                        "usage": {"prompt_tokens": 12, "completion_tokens": 2},
                    }).encode())
                return
            if block:
                # 卡在请求已派发、尚无响应头的边界。只由父进程发信号，不按时间猜测。
                release.wait(TIMEOUT)
                return
            if not stream:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({
                    "choices": [{"message": {"role": "assistant", "content": ANSWER}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 4, "completion_tokens": 2},
                }).encode())
                return
            chunks = [
                {"choices": [{"delta": {"content": "local "}}]},
                {"choices": [{"delta": {"content": "answer"}, "finish_reason": "stop"}]},
                {"choices": [], "usage": {"prompt_tokens": 4, "completion_tokens": 2}},
            ]
            if first_answer is not None and len(requests) == 1:
                chunks[0]["choices"][0]["delta"]["content"] = first_answer
                chunks[1]["choices"][0]["delta"]["content"] = ""
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for chunk in chunks:
                self.wfile.write(("data: " + json.dumps(chunk) + "\n\n").encode())
            self.wfile.write(b"data: [DONE]\n\n")

    with ThreadingHTTPServer(("127.0.0.1", 0), Model) as server:
        server.daemon_threads = False
        thread = threading.Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1/chat/completions", received, requests
        finally:
            release.set()
            server.shutdown()
            thread.join()


def fingerprint(root):
    return {p.relative_to(root): hashlib.sha256(p.read_bytes()).digest()
            for p in root.rglob("*") if p.is_file()}


def key_failures(root, replay):
    """只改临时样例的密钥。失败路径不应修复日志、重建密钥或输出明文。"""
    key = root / "keys" / "local" / "probe.key"
    saved = key.with_suffix(".saved")
    key.rename(saved)
    try:
        replay(failure="session key unavailable")
        check(not key.exists(), "回放擅自生成了新密钥")
        key.write_bytes(os.urandom(saved.stat().st_size))
        key.chmod(0o600)
        replay(failure="invalid session log")
    finally:
        saved.replace(key)


def command(binary, cli, action, root, endpoint):
    if not cli:
        return [binary, action, root, "" if action == "replay" else endpoint]
    args = [binary, action, "--dir", root, "--session", "probe"]
    if action != "replay":
        args += ["--endpoint", endpoint, "--model", "local", "--stream"]
    if action == "run":
        args += ["--command", "prompt", "--prompt", INPUT]
    return args


def execute(args, root, env, received, sig=None, failure=None):
    with subprocess.Popen(args, cwd=root, env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, stdin=subprocess.DEVNULL) as proc:
        try:
            if sig:
                check(received.wait(TIMEOUT), "本地端点未收到模型请求")
                proc.send_signal(sig)
            stdout, stderr = proc.communicate(timeout=TIMEOUT)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    if sig == signal.SIGKILL:
        check(proc.returncode == -signal.SIGKILL and not stdout, "未在派发后异常退出")
    elif failure:
        check(proc.returncode == 1 and not stdout and failure.encode() in stderr,
              f"预期拒绝 {failure!r}，实际退出码 {proc.returncode}，stderr={stderr!r}")
    else:
        check(proc.returncode == 0 and not stderr, f"程序退出码 {proc.returncode}，stderr={stderr!r}")
        return json.loads(stdout)


def verify_case(root, env, binary, cli, sig):
    root.mkdir()
    with local_model(block=sig is not None) as (endpoint, received, requests):
        def invoke(action, **kwargs):
            args = command(binary, cli, action, root, endpoint)
            return execute(args, root, env, received, **kwargs)

        def replay(**kwargs):
            before = fingerprint(root)
            view = invoke("replay", **kwargs)
            check(before == fingerprint(root), "只读回放改变了持久文件")
            return view

        receipt = invoke("run", sig=sig, failure="context canceled" if sig == signal.SIGINT else None)
        check(len(requests) == 1, "每轮只允许一次模型请求")
        path, accept, wire = requests[0]
        request = json.loads(wire)
        check(path == "/v1/chat/completions" and accept == "text/event-stream" and
              request["model"] == "local" and request["stream"] and
              request["stream_options"]["include_usage"] and
              request["messages"][-1] == {"role": "user", "content": INPUT},
              "实际 HTTP 请求和输入不符")
        state = replay()
        charge = len(wire) + request["max_tokens"]
        if sig == signal.SIGKILL:
            check(state["status"] == "running" and state["receipts"]["prompt"]["ack"] == "accepted",
                  "异常退出后回放没有保留开放尝试")
            for i in range(2):
                resumed = invoke("resume")
                state = replay()
                check(resumed["receipts"] == state["receipts"] and resumed["status"] == "interrupted",
                      "恢复后收执与回放不符")
                semantic = {k: v for k, v in state.items() if k != "last_seq"}
                if i:
                    check(semantic == previous, "第二次恢复重做了结算、输入或结果")
                    check(state["last_seq"] == previous_seq + 2, "第二次恢复追加了租约之外的事件")
                previous = semantic
                previous_seq = state["last_seq"]
            expected = "interrupted"
        elif sig == signal.SIGINT:
            expected = "canceled"
        else:
            expected = "completed"
            charge = 6
            receipt.pop("session_id", None)
            check(state["receipts"]["prompt"] == receipt and receipt["output"] == ANSWER and
                  state["messages"][-1]["content"] == ANSWER, "正常回复或收执不一致")
        command_receipt = state["receipts"]["prompt"]
        check(state["status"] == command_receipt["status"] == expected and
              command_receipt["ack"] == "executed" and state["charged_tokens"] == charge,
              f"终态或结算不符，预期 {expected} 和 {charge} tokens")
        if sig:
            check(not any(m["role"] == "assistant" for m in state["messages"]), "不完整结果进入模型历史")
        else:
            key_failures(root, replay)
        check(replay() == state and len(requests) == 1, "重启或回放重复发网或改变状态")
        code = 0 if sig is None else 1 if sig == signal.SIGINT else -signal.SIGKILL
        extra = "，恢复两次退出码均为 0" if sig == signal.SIGKILL else ""
        if sig is None:
            extra = "，缺钥与错钥回放退出码均为 1"
        print(f"{binary.name} 终态 {expected}，请求 {len(requests)} 次，结算 {charge} tokens，"
              f"退出码 {code}，只读回放退出码 0{extra}，追加请求 0 次", flush=True)


def verify_queue(root, env, binary, route=""):
    scene = {"reject": "换路准备拒绝", "drift": "主路计量变化", "unavailable": "主路计量不可用", "": "排队断点"}[route]
    charge = 28 if route in ("drift", "unavailable") else 69
    root.mkdir()
    start = subprocess.run([binary, "queue", root, route], cwd=root, env=env, timeout=TIMEOUT,
                           capture_output=True)
    check(start.returncode == 77 and not start.stderr, f"排队断点失败 {start}")

    def replay():
        before = fingerprint(root)
        view = execute([binary, "replay", root, ""], root, env, None)
        check(before == fingerprint(root), "排队断点回放改写了文件")
        return view

    initial = replay()
    pending = initial["receipts"]["pending"]
    check(initial["status"] == "running" and pending["ack"] == "accepted" and
          len(initial["inbox"]) == 1 and not initial.get("charged_tokens"), "排队现场不符")
    for _ in range(2):
        recovered = execute([binary, "recover", root, route], root, env, None)
        state = replay()
        check(state["status"] == state["receipts"]["original"]["status"] == "interrupted"
              and state["receipts"] == recovered["receipts"] and state["receipts"]["pending"] == pending
              and state["inbox"] == initial["inbox"] and state["messages"] == initial["messages"]
              and state["estimated_attempts"] == 1 and state["charged_tokens"] == charge,
              "恢复拒绝、收执或结算不符")
        state.pop("last_seq")
        if _:
            check(state == previous, "重复恢复改变了排队或费用")
        previous = state
    print(f"外部消费方{scene}退出码 77，请求 1 次，原命令 interrupted，待领取 accepted，"
          f"结算 {state['charged_tokens']} tokens，只读回放及两次恢复退出码均为 0，追加请求 0 次", flush=True)


def verify_processes(root, env, binary, cli):
    for mode, sig in (("complete", None), ("cancel", signal.SIGINT), ("crash", signal.SIGKILL)):
        verify_case(root / f"{binary.name}-{mode}", env, binary, cli, sig)


def verify_fork(root, env, binary, parent):
    """CLI 分叉、重试和子会话续写均使用独立进程。"""
    def invoke(action, session, *flags):
        args = [binary, action, "--dir", root, "--session", session, *flags]
        return execute(args, root, env, None)

    session = parent["session_id"]
    flags = ("--command", "fork-once", "--through", str(parent["last_seq"]), "--offline")
    receipt = invoke("fork", session, *flags)
    child = receipt["child_session_id"]
    check(child and child != session and invoke("fork", session, *flags) == receipt,
          "同一分叉指令未返回原收执")
    replay = invoke("replay", child)
    check(replay["messages"] == parent["messages"] and replay["charged_tokens"] == 0
          and replay["fork"]["through_seq"] == parent["last_seq"]
          and replay["fork"]["seed_length"] == len(parent["messages"]), "种子或预算不符")
    invoke("resume", child, "--offline", "--command", "continue", "--prompt", "child")
    updated = invoke("replay", child)
    check(updated["messages"][:-2] == parent["messages"]
          and updated["receipts"]["continue"]["output"] == "child", "分叉续写或重放失败")
    check(invoke("replay", session) == parent, "分支改变父会话")
    print("CLI 分叉、重复提交、独立续写及父子回放退出码均为 0", flush=True)
    return child


def reject_downgrade(root, env, previous, session, scene, failure="unsupported session event"):
    """在新日志上启动旧版写模式。拒绝必须发生在获取写权和修改日志之前。"""
    before = fingerprint(root)
    execute([previous, "resume", "--dir", root, "--session", session, "--offline",
             "--command", "unexpected", "--prompt", "unexpected"], root, env,
            None, failure=failure)
    check(before == fingerprint(root), "旧程序在拒绝续写前改变了文件")
    print(f"旧制品遇到{scene}日志拒绝续写，退出码 1，文件不变，{failure}", flush=True)
