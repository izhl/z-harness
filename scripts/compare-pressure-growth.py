"""S5 独立增长历史。每轮两个进程，按同一历史长度逐段比较，不能替代持续主档。"""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import runpy
from math import ceil
from statistics import median
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
DRIVER = HERE / "compare-pressure.py"
FIX = HERE / "testdata"
P = runpy.run_path(str(DRIVER))
BASE, sha = P["BASE"], P["sha"]
SOURCES = ("growth.go", "handoff.go", "pressure.go", "pressure_growth.go", "meters.go.txt")
FILES = {f.name:sha(f) for f in [Path(__file__), DRIVER, *(FIX/n for n in SOURCES)]}
HEX = re.compile("[a-f0-9]{64}")
CASES = [[dict(**P["case"](mode, schedule, size, 4), History=n, Add=delta, Rotate=i%size)
          for i,(schedule,n,delta) in enumerate(zip(schedules, depths, additions))]
         for mode,size,schedules,depths,additions in (
             ("double8", 8, ("paired","batch","paired"), (8,16,32), (8,16,4)),
             ("branch16", 2, ("batch","paired","batch"), (4,8,16), (4,8,4)))]


def require(ok, message):
    if not ok:
        raise ValueError(message)


def build(tmp, rev, role):
    # 原采集器在独立归档中安装相同测点。仅调整临时模型，保留 16 个父来源，
    # 从 4 条子输入起步，每代读取一次，工具调用 ID 在整个会话中唯一。
    binary = P["build"](tmp, rev, role == "race", role == "full")
    dst = tmp/"repo/scripts/testdata"
    change = P["change"]
    change(dst/"pressure.go", "func main()", "func pressureMain()")
    change(dst/"growth.go", "type coverage struct {", "type coverage struct {\nfragments int")
    change(dst/"growth.go", "index, ok := c.ids[a.ToolCallID]",
           "if a.Offset != 0 {return c.verifyFragment(a)}; index, ok := c.ids[a.ToolCallID]")
    change(dst/"pressure.go", "c.mask = 0", "c.mask, c.fragments = 0, 0")
    change(dst/"pressure.go", "if int(e.Seq) != i+1", "if c.fragments!=priorReads || int(e.Seq) != i+1")
    change(dst/"handoff.go", 'ID: "read"', 'ID: fmt.Sprint("read-", m.calls)')
    change(dst/"handoff.go", "w.current = h\n\tfor i := range w.n {",
           "w.current = h\n\tinitial:=w.n; if w.parent!=nil {initial=4}; for i := range initial {")
    (dst/SOURCES[3]).write_bytes((FIX/SOURCES[3]).read_bytes())
    subprocess.run(["go","build","-mod=readonly","-trimpath",*(["-race"] if role=="race" else []),
                    "-o",binary,*SOURCES[:4]], cwd=dst, check=True)
    return binary


def launch(out, go, commit, roles):
    out.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as d:
        binaries, infos = {}, {}
        for role in roles:
            dest = Path(d)/role
            dest.mkdir()
            rev = BASE if role=="old" else commit
            binaries[role] = build(dest, rev, role)
            infos[role] = dict(suite="growth",go=go,rev=rev,role=role,binary=sha(binaries[role]),
                               files=FILES,procs=4,host=platform.platform())
        for i in range(3):
            for j,cases in enumerate(CASES if i%2==0 else CASES[::-1]):
                for role in (roles[:2] if i%2==0 else roles[:2][::-1]):
                    P["trial"](binaries[role], out/role, cases, 0, i*2+j+1, infos[role])
        for role in roles[2:]:
            for j,cases in enumerate(CASES):
                P["trial"](binaries[role], out/role, cases, 0, j+1, infos[role])


def operations(lanes, count, width, wall):
    require(len(lanes)==width and len(set(map(str,lanes)))==width, "订阅或写者重复、遗漏")
    samples, starts, ends, gap, slowest = [], [], [], 0, 0
    for lane in lanes:
        require(len(lane)==count, "操作数不符")
        prev = 0
        for start, d in lane:
            require(type(start)==type(d)==int and prev <= start < start+d <= wall, "时间戳越界")
            gap = max(gap,start+d-prev)
            prev = start+d
            samples.append(d)
        starts.append(lane[0][0])
        ends.append(prev)
        slowest = max(slowest,sorted(x[1] for x in lane)[ceil(.99*count)-1])
    require(max(starts)<min(ends), "并发参与者无共同推进区间")
    samples.sort()
    metrics = {"p"+str(n):samples[ceil(n*len(samples)/100)-1] for n in (50,95,99)}
    metrics.update(max=samples[-1],worst_p99=slowest,gap=gap,finish_gap=max(ends)-min(ends),
                   ns_per_op=wall/len(samples))
    return metrics, (max(starts),min(ends))


def resources(sample):
    fields = ("fd","goroutines","peak_rss","rss","heap","allocated")
    require(all(type(sample[k])==int and sample[k]>0 for k in fields)
            and 0<=sample["proofs"]<=16, "资源缺失或证明超量")
    return {k:sample[k] for k in fields}


def process(path, cases, shapes, seen, duration):
    with gzip.open(path,"rb") as stream:
        rows = [json.loads(line) for line in stream]
    require(len(rows)==4, "增长段或排空记录缺失")
    mode = cases[0]["Mode"]
    roots = 16 if mode=="branch16" else 0
    release = 81 if roots else 155
    prev = charged = allocated = 0
    result = {}
    for i, (row, spec) in enumerate(zip(rows,cases)):
        size, readers, delta = spec["Size"], spec["Readers"], spec["Add"]
        label = mode+"-"+str(spec["History"])
        require(row["case"]==spec and row["round"]==i and
                row["order"]==[(i+j)%size for j in range(size)], "顺序或规模改变")
        last = release+3+19*delta+18*bool(roots)
        frames = size*readers*release
        require(row["release_seq"]==release and row["last"]==[last]*size and
                row["checks"]==frames*roots and row["fragment_checks"]==frames*i*bool(roots),
                "增长不连续或来源数不符")
        release = last+1
        require(len(row["release"])==len(row["final"])==len(row["charged"])==size and
                len(row["parent"] or [])==size*bool(roots) and min(row["charged"])>charged and
                all(HEX.fullmatch(x) for x in row["release"]+row["final"]+(row["parent"] or [])),
                "回执、费用或释放信息缺失")
        charged = max(row["charged"])
        state = [row[k] for k in ("final","parent","charged","last")]
        require(shapes.setdefault(label,state)==state, "历史视图或账本不同 "+label)
        wall = row["wall_ns"]
        require(0<wall and len(row["resume"])==2*size and min(row["resume"])>0 and
                wall+sum(row["resume"])<=row["batch_ns"]<=row["time_ns"]-prev and
                0<row["tail_bytes"]<=row["total_read"] and row["tail_calls"]>=size*readers and
                0<=row["retained"]<=16 and row["setup"]["scan"]>0, "时长、证明或读量异常")
        prev = row["time_ns"]
        locks = row["locks"]
        require(0<locks["longest"]<=locks["wait"] and
                min(locks[k] for k in ("count","verify","sync","hold"))>0, "锁或同步测点缺失")
        metrics = {k:row[k] for k in ("wall_ns","batch_ns","tail_bytes","tail_calls","total_read")}
        metrics.update(resume_ns=max(row["resume"]),lock_wait=locks["longest"])
        spans = []
        for name,n,width in (("next",row["release_seq"],size*readers),("write",delta,size)):
            timings, span = operations(row[name],n,width,wall)
            spans.append(span)
            metrics.update({name+"_"+k:v for k,v in timings.items()})
        require(max(s[0] for s in spans)<min(s[1] for s in spans), "读写串行")
        record = hashlib.sha256(json.dumps([row["next"],row["write"],row["resume"]]).encode()).hexdigest()
        for token in [record,*row["release"]]:
            require(token not in seen, "原始时间向量或释放摘要复用")
            seen.add(token)
        active, idle = resources(row["active"]), resources(row["resources"])
        require(active["goroutines"]>1 and allocated < active["allocated"]<=idle["allocated"],
                "未测活动资源或累计分配回退")
        metrics.update({k:max(active[k],idle[k]) for k in idle})
        metrics["allocated"] -= allocated
        allocated = idle["allocated"]
        result[label] = metrics
    drain = resources(rows[-1]["drained"])
    elapsed = rows[-1]["elapsed_ns"]
    require(prev<elapsed and abs(duration-elapsed)<5*10**9 and drain["allocated"]>=allocated,
            "排空时长或计量异常")
    result[mode+"-drained"] = dict(drain,elapsed_ns=elapsed)
    return result


def collect(folder, go, rev, role, shapes, seen):
    groups, logs = {}, {}
    with tempfile.TemporaryDirectory() as d:
        binary = sha(build(Path(d),rev,role))
    count = 6 if role in ("old","new") else 2
    for path in folder.glob("*.json"):
        m = json.loads(path.read_bytes())
        require(m["order"] not in logs, "进程序号重复")
        logs[m["order"]] = m
    require(set(logs)==set(range(1,count+1)) and len(list(folder.iterdir()))==3*count,
            "失败进程、缺失档或额外档案")
    end = 0
    for n in range(1,count+1):
        m = logs[n]
        uid = m["uid"]
        require(re.fullmatch("[0-9a-f]{32}",uid) and uid not in seen and m["raw"] not in seen,
                "采样重复")
        seen.update((uid,m["raw"]))
        cases = CASES[(n-1)%2 if n not in (3,4) else n%2]
        path = folder/(uid+".jsonl.gz")
        require(m["cases"]==cases and m["role"]==role and m["suite"]=="growth" and
                m["go"]==go and m["rev"]==rev and m["files"]==FILES and m["binary"]==binary and
                m["procs"]==4 and m["seconds"]==0 and m["host"]==platform.platform() and
                m["exit"]==0 and m["raw"]==sha(path) and not (folder/(uid+".stderr")).read_bytes()
                and end<m["start"]<m["ended"] and m["ended"]-m["start"]<360*10**9,
                "构建、命令、退出码或时间异常")
        end = m["ended"]
        for label,metrics in process(path,cases,shapes,seen,end-m["start"]).items():
            groups.setdefault(label,[]).append(metrics)
    return groups,[logs[n] for n in sorted(logs)]


def bounds(rows):
    # 吞吐用每次操作分摊的墙钟时间表示。总读量和累计分配沿用主档的绝对字节预算，
    # 其他波动容差只取该档优化前独立三轮的极差。
    require(len(rows)==3, "增长校准不足三轮")
    out = {}
    for key in rows[0]:
        v = [r[key] for r in rows]
        spread = median(v)*.10+65536 if key in ("total_read","allocated") else max(v)-min(v)
        out[key] = dict(upper=max(v)+spread,middle=median(v)+spread,spread=spread)
    return out


def calibrate(folder, go, seen):
    shapes = {}
    groups, logs = collect(folder/"old",go,BASE,"old",shapes,seen)
    return dict(base=BASE,go=go,files=FILES,program=logs[0]["binary"],host=logs[0]["host"],
                shapes=shapes,samples=[m["raw"] for m in logs],
                limits={k:bounds(rows) for k,rows in groups.items()})


def compare(folder, go, rev, frozen, seen):
    shapes = frozen["shapes"].copy()
    groups, logs = {}, {}
    for role in ("old","new","full","race"):
        groups[role],logs[role] = collect(folder/role,go,BASE if role=="old" else rev,role,shapes,seen)
    require(shapes==frozen["shapes"] and len({v[0]["binary"] for v in logs.values()})==4,
            "程序对照缺失或状态改变")
    end = 0
    for i,(a,b) in enumerate(zip(logs["old"],logs["new"])):
        if i in (2,3):
            a,b = b,a
        require(end<a["start"]<a["ended"]<=b["start"], "未独立交替运行")
        end = b["ended"]
    require(end<logs["full"][0]["start"] and logs["full"][-1]["ended"]<logs["race"][0]["start"],
            "竞态或全验采集顺序不符")
    failed = []
    for label, metrics in frozen["limits"].items():
        for field, cap in metrics.items():
            if field.endswith("_p50"):
                continue
            old,new = ([r[field] for r in groups[role][label]] for role in ("old","new"))
            if (max(new)>cap["upper"] or median(new)>min(cap["middle"],median(old)+cap["spread"]) or
                (field in ("wall_ns","next_p99","write_p99","write_ns_per_op","next_ns_per_op")
                 and max(new)-min(new)>2*cap["spread"])):
                failed.append([label,field])
    return failed


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=["baseline","pairs","verify"])
    p.add_argument("root",type=Path,help="两版工具链共用的外部证据根目录")
    p.add_argument("--sha256",help="校准阶段打印的冻结摘要")
    args = p.parse_args()
    root = args.root.resolve()
    require(HERE.parent not in [root,*root.parents], "证据必须在仓库外")
    os.environ.update(GOMAXPROCS="4",GOWORK="off",GOPROXY="off",GOTOOLCHAIN="local",GOFLAGS="",GOENV="off")
    go = subprocess.check_output(["go","version"],text=True).strip()
    version = go.split()[2]
    require(version in ("go1.27.5","go1.26.12"), "工具链不符")
    baseline = root/("baseline-"+version[2:])/"growth"
    criteria = baseline/"frozen.json"
    seen = set()
    if args.action=="baseline":
        launch(baseline,go,BASE,["old"])
        data = calibrate(baseline,go,seen)
        with criteria.open("x") as f:
            json.dump(data,f,indent=2)
        print(version,sha(criteria),flush=True)
        return
    require(sha(criteria)==args.sha256, "冻结摘要不符")
    frozen = calibrate(baseline,go,seen)
    require(frozen==json.loads(criteria.read_bytes()), "校准与冻结值不符")
    def git(*args):
        return subprocess.check_output(["git",*args],cwd=HERE,text=True).strip()
    rev = git("rev-parse","HEAD")
    require(rev!=BASE and not git("status","--porcelain"), "须为干净的新候选")
    folder = root/rev/version/"growth"
    if args.action=="pairs":
        launch(folder,go,rev,["old","new","full","race"])
    failed = compare(folder,go,rev,frozen,seen)
    require(rev==git("rev-parse","HEAD") and not git("status","--porcelain"), "候选已改变")
    print(json.dumps(dict(go=go,commit=rev,criteria=sha(criteria),failed=failed)))
    require(not failed, "增长历史性能未过")


if __name__=="__main__":
    main()
