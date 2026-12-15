"""End-to-end run of the Temporal runtime against a real Temporal server (docker compose).

    docker compose -f temporal/docker-compose.yml up -d
    uv run python -m temporal.e2e

Each scenario drives real worker processes (`python -m temporal.worker`) and the starter CLI:

  gates      approval update + a real 5-second timer, both waiting in parallel -> succeeded
  override   override_timer signal on a 10-day timer, then approve -> succeeded
  saga       StepFailure in P5 -> C5_rollback, C3_unstage -> rolled_back
  reject     approval rejected -> parallel timer cancelled, C3_unstage -> rolled_back
  hard-kill  the worker process dies (os._exit(137)) inside P2; a new worker process takes over
             after the heartbeat timeout; finished steps are not re-run; history replays cleanly
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Callable

from temporalio.client import Client, WorkflowHandle
from temporalio.worker import Replayer

from .activities.run_step import EXECUTIONS_NS
from .shared import TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE
from .store import open_store
from .workflows.orchestrator import OrchestratorWorkflow

ROOT = Path(__file__).resolve().parent.parent
GOAL = "Upgrade the AI platform cluster to 1.9.0"


class Env:
    def __init__(self, address: str, namespace: str, store_path: str):
        self.address, self.namespace, self.store_path = address, namespace, store_path
        self.task_queue = f"e2e-{uuid.uuid4().hex[:6]}"
        self.env = {
            **os.environ,
            "TEMPORAL_ADDRESS": address,
            "TEMPORAL_NAMESPACE": namespace,
            "TEMPORAL_TASK_QUEUE": self.task_queue,
            "TEMPORAL_STORE_PATH": store_path,
            "TEMPORAL_HEARTBEAT_TIMEOUT": "5",
            "MOCK_LATENCY_SCALE": os.environ.get("MOCK_LATENCY_SCALE", "0.1"),
        }

    def worker(self) -> subprocess.Popen:
        p = subprocess.Popen([sys.executable, "-m", "temporal.worker"], cwd=ROOT, env=self.env)
        time.sleep(2)
        return p

    def cli(self, *args: str) -> str:
        out = subprocess.run(
            [sys.executable, "-m", "temporal.starter", *args], cwd=ROOT, env=self.env, check=True, capture_output=True, text=True
        )
        return out.stdout


async def wait_status(h: WorkflowHandle, pred: Callable[[dict], bool], timeout: float = 60) -> dict:
    deadline = time.monotonic() + timeout
    while True:
        try:
            st = await h.query("status")
            if pred(st):
                return st
        except Exception:  # noqa: BLE001 - no worker yet
            st = None
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting; last status {st}")
        await asyncio.sleep(0.5)


def gates_waiting(*ids: str) -> Callable[[dict], bool]:
    return lambda st: sorted(w["step_id"] for w in st["waiting"]) == sorted(ids)


def check(cond: bool, msg: str) -> None:
    print(("  ok   " if cond else "  FAIL ") + msg, flush=True)
    if not cond:
        raise AssertionError(msg)


def start(e: Env, wid: str, cluster: str, delay: str = "10d", faults: dict | None = None) -> None:
    args = ["start", GOAL, "--id", wid, "-p", f"cluster_id={cluster}", "-p", "target_version=1.9.0", "-p", f"maintenance_window_delay={delay}"]
    if faults:
        args += ["--faults", json.dumps(faults)]
    print("  " + e.cli(*args).splitlines()[0], flush=True)


async def scenario_gates(e: Env, client: Client, sfx: str) -> None:
    wid = f"e2e-gates-{sfx}"
    start(e, wid, f"e2e-gates-{sfx}", delay="5s")
    h = client.get_workflow_handle(wid)
    await wait_status(h, gates_waiting("P4a_change_approval", "P4b_maintenance_window"))
    out = json.loads(e.cli("approve", wid, "--approver", "cab"))
    check(out == {"step_id": "P4a_change_approval", "approved": True}, "approve update accepted")
    rep = json.loads(e.cli("result", wid))  # the 5s timer fires on the server
    check(rep["status"] == "succeeded", f"gates: status {rep['status']}")


async def scenario_override(e: Env, client: Client, sfx: str) -> None:
    wid = f"e2e-override-{sfx}"
    start(e, wid, f"e2e-override-{sfx}")
    h = client.get_workflow_handle(wid)
    await wait_status(h, gates_waiting("P4a_change_approval", "P4b_maintenance_window"))
    bad = subprocess.run(
        [sys.executable, "-m", "temporal.starter", "approve", wid, "--step", "P3_prepare_stage"],
        cwd=ROOT, env=e.env, capture_output=True, text=True,
    )
    check(bad.returncode == 2, "approve on a non-gate step is rejected by the update validator")
    e.cli("override-timer", wid, "--by", "oncall")
    await wait_status(h, gates_waiting("P4a_change_approval"))
    e.cli("approve", wid)
    rep = json.loads(e.cli("result", wid))
    check(rep["status"] == "succeeded", f"override: status {rep['status']}")


async def scenario_saga(e: Env, client: Client, sfx: str) -> None:
    wid = f"e2e-saga-{sfx}"
    start(e, wid, f"e2e-saga-{sfx}", faults={"fail": {"tool": "platform_upgrade_workers"}})
    h = client.get_workflow_handle(wid)
    await wait_status(h, gates_waiting("P4a_change_approval", "P4b_maintenance_window"))
    e.cli("approve", wid)
    e.cli("override-timer", wid)
    rep = json.loads(e.cli("result", wid))
    check(rep["status"] == "rolled_back", f"saga: status {rep['status']}")
    check([c["agent"] for c in rep["compensations"]] == ["C5_rollback", "C3_unstage"], "saga: compensations C5 then C3")


async def scenario_reject(e: Env, client: Client, sfx: str) -> None:
    wid = f"e2e-reject-{sfx}"
    start(e, wid, f"e2e-reject-{sfx}")
    h = client.get_workflow_handle(wid)
    await wait_status(h, gates_waiting("P4a_change_approval", "P4b_maintenance_window"))
    e.cli("reject", wid, "--approver", "cab", "--comment", "change freeze")
    rep = json.loads(e.cli("result", wid))
    steps = {s["id"]: s["status"] for s in rep["steps"]}
    check(rep["status"] == "rolled_back", f"reject: status {rep['status']}")
    check(steps["P4b_maintenance_window"] == "cancelled", "reject: parallel timer cancelled")
    check([c["undo"] for c in rep["compensations"]] == ["P3_prepare_stage"], "reject: only P3 unstaged")


async def scenario_hard_kill(e: Env, client: Client, sfx: str, worker: subprocess.Popen) -> subprocess.Popen:
    wid = f"e2e-kill-{sfx}"
    faults = {"kill": {"step": "P2_backup_verify", "before_tool": "platform_record_known_good", "mode": "process"}}
    start(e, wid, f"e2e-kill-{sfx}", faults=faults)
    code = worker.wait(timeout=60)
    check(code == 137, f"worker process died with exit code {code}")
    print("  starting a new worker process", flush=True)
    worker = e.worker()
    h = client.get_workflow_handle(wid)
    await wait_status(h, gates_waiting("P4a_change_approval", "P4b_maintenance_window"), timeout=90)
    e.cli("approve", wid)
    e.cli("override-timer", wid)
    rep = json.loads(e.cli("result", wid))
    check(rep["status"] == "succeeded", f"hard-kill: status {rep['status']}")
    store = open_store(e.store_path)
    ex = {i.key: i.value["count"] for i in store.search((EXECUTIONS_NS, wid), limit=100)}
    check(ex["P0_discovery"] == 1 and ex["P1_precheck"] == 1, f"finished steps not re-run: {ex}")
    check(ex["P2_backup_verify"] == 2, "P2 re-ran once on the new worker")
    await Replayer(workflows=[OrchestratorWorkflow]).replay_workflow(await h.fetch_history())
    check(True, "history replays deterministically (Replayer)")
    return worker


async def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--address", default=TEMPORAL_ADDRESS)
    ap.add_argument("--namespace", default=TEMPORAL_NAMESPACE)
    args = ap.parse_args()
    client = await Client.connect(args.address, namespace=args.namespace)
    store_path = os.path.join(tempfile.mkdtemp(prefix="dao-temporal-e2e-"), "store.sqlite")
    e = Env(args.address, args.namespace, store_path)
    sfx = uuid.uuid4().hex[:6]
    print(f"e2e: server={args.address} task_queue={e.task_queue} store={store_path}", flush=True)
    worker = e.worker()
    try:
        for name, fn in [("gates", scenario_gates), ("override", scenario_override), ("saga", scenario_saga), ("reject", scenario_reject)]:
            print(f"[{name}]", flush=True)
            await fn(e, client, sfx)
        print("[hard-kill]", flush=True)
        worker = await scenario_hard_kill(e, client, sfx, worker)
    finally:
        if worker.poll() is None:
            worker.terminate()
            worker.wait(timeout=30)
    print("e2e: all scenarios passed", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
