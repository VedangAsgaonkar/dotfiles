import dataclasses
import subprocess
import sys
from datetime import datetime

from roach.slurm import hold
from roach.slurm.clusters import marlowe

LOCAL = dataclasses.replace(marlowe.MARLOWE, submit_host=None)
EXCLUDE = "n[01,15,26]"

KINDS = {
    "1gpu": dict(
        resources=dataclasses.replace(
            marlowe.H100_PREEMPT, gpus="1", exclusive=False, exclude=EXCLUDE, time="1:00:00"
        ),
        per_round=4,
        hours=set(range(24)),
        refill_when_empty=True,
        cap=192,
        idle_exit_secs=600,
    ),
    "8gpu": dict(
        resources=dataclasses.replace(
            marlowe.H100_PREEMPT, exclusive=False, cpus_per_task=12, mem="1600G", exclude=EXCLUDE, time="4:00:00"
        ),
        array="0-15%4",
        refill_below=4,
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


def pending(name: str, arrays_only: bool = False) -> int:
    out = subprocess.run(
        ["squeue", "-h", "-r", "-u", subprocess.getoutput("id -un"), "-n", f"hold-{name}", "-t", "PENDING", "-o", "%K|%r"],
        capture_output=True, text=True, check=True,
    ).stdout
    rows = [line.split("|", 1) for line in out.splitlines() if line]
    return sum(1 for task, reason in rows if "held" not in reason.lower() and (not arrays_only or task.isdigit()))


def submit(kind: str, why: str) -> None:
    k = KINDS[kind]
    name = f"pool-{kind}"
    if "array" in k:
        w = pending(name, arrays_only=True)
        if w >= k["refill_below"]:
            return
        print(f"{now()} {name} ({why}): {w} array holds waiting, below {k['refill_below']}, submitting array {k['array']}")
        hold(k["resources"], cluster=LOCAL, name=name, log_root="~/scratch/marlowe-pool/logs",
             idle_exit_secs=k["idle_exit_secs"], array=k["array"])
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


def tick() -> None:
    reap()
    t = datetime.now()
    for kind, k in KINDS.items():
        try:
            if "array" in k:
                submit(kind, "array")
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
