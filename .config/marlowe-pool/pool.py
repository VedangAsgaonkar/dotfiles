import dataclasses
import itertools
import subprocess
import sys
import time
from datetime import datetime

from roach.slurm import hold
from roach.slurm.clusters import marlowe

LOCAL = dataclasses.replace(marlowe.MARLOWE, submit_host=None)
EXCLUDE = "n[01,15,26]"
MAX_SUBMIT = 250

KINDS = {
    "1gpu": dict(
        resources=dataclasses.replace(
            marlowe.H100_PREEMPT, gpus="1", exclusive=False, exclude=EXCLUDE, time="1:00:00"
        ),
        per_round=4,
        hours=set(range(24)),
        refill_when_empty=True,
        cap=96,
        idle_exit_secs=600,
    ),
    "8gpu": dict(
        resources=dataclasses.replace(
            marlowe.H100_PREEMPT, exclusive=False, cpus_per_task=12, mem="1600G", exclude=EXCLUDE, time="4:00:00"
        ),
        array="0-15%1",
        min_array=4,
        merge_within=12 * 3600,
        idle_exit_secs=None,
    ),
    "batch8": dict(
        resources=dataclasses.replace(marlowe.H100, exclude=EXCLUDE),
        per_round=1,
        hours={9},
        refill_when_empty=False,
        cap=2,
        idle_exit_secs=7200,
    ),
}


def now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def pending(name: str) -> int:
    out = subprocess.run(
        ["squeue", "-h", "-r", "-u", subprocess.getoutput("id -un"), "-n", f"hold-{name}", "-t", "PENDING", "-o", "%r"],
        capture_output=True, text=True, check=True,
    ).stdout
    return sum(1 for reason in out.splitlines() if reason and "held" not in reason.lower())


def account_jobs(account: str) -> int:
    out = subprocess.run(["squeue", "-h", "-r", "-A", account, "-o", "%i"], capture_output=True, text=True, check=True).stdout
    return len(out.split())


def array_size(spec: str) -> int:
    return sum(int(b or a) - int(a) + 1 for a, _, b in (r.partition("-") for r in spec.split("%")[0].split(",")))


def submit(kind: str, why: str) -> None:
    k = KINDS[kind]
    name = f"pool-{kind}"
    if "array" in k:
        used = account_jobs(k["resources"].account)
        full, rest = divmod(max(0, MAX_SUBMIT - used), array_size(k["array"]))
        specs = [k["array"]] * full
        if rest >= k["min_array"]:
            specs.append(f"0-{rest - 1}%{k['array'].split('%')[1]}")
        if not specs:
            return
        print(f"{now()} {name} ({why}): account {used}/{MAX_SUBMIT}, submitting array(s) {' '.join(specs)}")
        for spec in specs:
            hold(k["resources"], cluster=LOCAL, name=name, log_root="~/scratch/marlowe-pool/logs",
                 idle_exit_secs=k["idle_exit_secs"], array=spec)
        return
    w = pending(name)
    if why == "empty" and w:
        return
    n = max(0, min(k["per_round"], k["cap"] - w))
    print(f"{now()} {name} ({why}): {w} waiting, cap {k['cap']}, submitting {n}")
    for _ in range(n):
        hold(k["resources"], cluster=LOCAL, name=name, log_root="~/scratch/marlowe-pool/logs", idle_exit_secs=k["idle_exit_secs"])


def reap() -> None:
    names = ",".join(f"hold-pool-{kind}" for kind in KINDS)
    out = subprocess.run(
        ["squeue", "-h", "-r", "-u", subprocess.getoutput("id -un"), "-n", names, "-t", "PENDING,REQUEUE_HOLD", "-o", "%i|%T|%r"],
        capture_output=True, text=True, check=True,
    ).stdout
    ids = [i for i, state, reason in (line.split("|", 2) for line in out.splitlines() if line)
           if state == "REQUEUE_HOLD" or "held" in reason.lower()]
    if ids:
        subprocess.run(["scancel", *ids], check=True)
        print(f"{now()} reaped {len(ids)} held: {' '.join(ids)}")


def small_arrays(name: str, size: int) -> list[tuple[str, int, float]]:
    out = subprocess.run(
        ["squeue", "-h", "-r", "-u", subprocess.getoutput("id -un"), "-n", f"hold-{name}", "-o", "%F|%K|%T|%V|%r"],
        capture_output=True, text=True, check=True,
    ).stdout
    arrays = {}
    for line in out.splitlines():
        if not line:
            continue
        aid, task, state, submitted, reason = line.split("|", 4)
        if not task.isdigit():
            continue
        a = arrays.setdefault(aid, dict(n=0, ok=True, at=datetime.fromisoformat(submitted).timestamp()))
        a["n"] += 1
        a["ok"] = a["ok"] and state == "PENDING" and "held" not in reason.lower()
    return [(aid, a["n"], a["at"]) for aid, a in arrays.items() if a["ok"] and a["n"] < size]


def pick_merge(arrays: list[tuple[str, int, float]], free: int, size: int, now_ts: float, within: int) -> list[str]:
    recent = sorted((a for a in arrays if now_ts - a[2] <= within), key=lambda a: -a[2])[:12]
    best = None
    for r in range(2, len(recent) + 1):
        for combo in itertools.combinations(recent, r):
            total = sum(a[1] for a in combo)
            if size - free <= total <= size:
                key = (size - total, max(now_ts - a[2] for a in combo))
                if best is None or key < best[0]:
                    best = (key, combo)
    return [a[0] for a in best[1]] if best else []


def merge(kind: str) -> None:
    k = KINDS[kind]
    name = f"pool-{kind}"
    size = array_size(k["array"])
    free = max(0, MAX_SUBMIT - account_jobs(k["resources"].account))
    arrays = small_arrays(name, size)
    ids = pick_merge(arrays, free, size, datetime.now().timestamp(), k["merge_within"])
    if not ids:
        return
    sizes = {aid: n for aid, n, _ in arrays}
    parts = " ".join(f"{aid}({sizes[aid]})" for aid in ids)
    print(f"{now()} {name} (merge): cancelling {parts} + {free} free -> array {k['array']}")
    subprocess.run(["scancel", "-t", "PENDING", *ids], check=True)
    time.sleep(2)
    hold(k["resources"], cluster=LOCAL, name=name, log_root="~/scratch/marlowe-pool/logs",
         idle_exit_secs=k["idle_exit_secs"], array=k["array"])


def tick() -> None:
    reap()
    t = datetime.now()
    for kind, k in KINDS.items():
        try:
            if "array" in k:
                submit(kind, "array")
                merge(kind)
            elif t.minute < 5 and t.hour in k["hours"]:
                submit(kind, "round")
            elif k["refill_when_empty"]:
                submit(kind, "empty")
        except RuntimeError as e:
            why = next((l for l in str(e).splitlines() if "error:" in l), str(e).splitlines()[0])
            print(f"{now()} pool-{kind}: submit FAILED: {why.strip()}")


if sys.argv[1] == "tick":
    tick()
else:
    submit(sys.argv[1], "round")
