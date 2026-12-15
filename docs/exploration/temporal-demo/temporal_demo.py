"""Helpers for the narrated Temporal terminal demo (demo.sh): compact views of a workflow.

    uv run python temporal_demo.py show   <workflow-id> <label>
    uv run python temporal_demo.py pending <workflow-id> <label>  # server view, no worker needed
    uv run python temporal_demo.py wait   <workflow-id> gates|timer|closed|step:<id> [timeout]
    uv run python temporal_demo.py execs  <workflow-id>          # needs TEMPORAL_STORE_PATH
    uv run python temporal_demo.py replay <workflow-id>
    uv run python temporal_demo.py runs   <workflow-id>
"""
import asyncio
import json
import os
import sys
import time

from temporalio.api.enums.v1 import PendingActivityState
from temporalio.client import Client
from temporalio.worker import Replayer

from temporal.activities.run_step import EXECUTIONS_NS
from temporal.shared import TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE
from temporal.store import open_store
from temporal.workflows.orchestrator import OrchestratorWorkflow

G, Y, D, R = "\033[32m", "\033[33m", "\033[2m", "\033[0m"


async def client() -> Client:
    return await Client.connect(TEMPORAL_ADDRESS, namespace=TEMPORAL_NAMESPACE)


async def show(wid: str, label: str) -> None:
    h = (await client()).get_workflow_handle(wid)
    desc = await h.describe()
    st = await h.query("status")
    print(f"\n== {label}: execution={desc.status.name} status={st['status']} run={st['run_number']}")
    done = sorted(s for s, v in st["steps"].items() if v == "succeeded")
    print("   completed:", done)
    other = {s: v for s, v in st["steps"].items() if v != "succeeded"}
    if other:
        print("   not ok:   ", json.dumps(other))
    waiting = [
        {"type": w["type"], "step": w["step_id"], **({"wake_at": w["wake_at"]} if "wake_at" in w else {})}
        for w in st["waiting"]
    ]
    if waiting:
        print("   waiting on:", json.dumps(waiting))
    pend = [f"{p.activity_type.name} attempt={p.attempt} {PendingActivityState.Name(p.state).replace('PENDING_ACTIVITY_STATE_', '')}"
            for p in desc.raw_description.pending_activities]
    if pend:
        print("   pending activities:", pend)
    if st["compensations"]:
        state = await h.query("state")
        comps = sorted(state["compensations"].items(), key=lambda kv: kv[1]["round"])
        print("   compensations (in order):", [f"{c['agent']} undoes {sid}: {c['status']}" for sid, c in comps])
    if st.get("report"):
        retried = {s["id"]: s["attempt"] for s in st["report"]["steps"] if (s.get("attempt") or 1) > 1}
        if retried:
            print("   retried steps (attempt):", json.dumps(retried))


async def pending(wid: str, label: str) -> None:
    """Server-side view only (DescribeWorkflowExecution): works while no worker is alive."""
    desc = await (await client()).get_workflow_handle(wid).describe()
    print(f"\n== {label}: execution={desc.status.name} (from the Temporal server, no worker needed)")
    for p in desc.raw_description.pending_activities:
        st = PendingActivityState.Name(p.state).replace("PENDING_ACTIVITY_STATE_", "")
        line = f"   pending activity {p.activity_type.name}: attempt={p.attempt} state={st}"
        if p.HasField("last_failure"):
            line += f"  last failure: {p.last_failure.message}"
        print(line)


async def wait(wid: str, what: str, timeout: float) -> None:
    h = (await client()).get_workflow_handle(wid)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if what == "closed":
                if (await h.describe()).status.name != "RUNNING":
                    return
            else:
                st = await h.query("status")
                kinds = sorted(w["type"] for w in st["waiting"])
                if what == "gates" and kinds == ["approval", "timer"]:
                    return
                if what == "timer" and kinds == ["timer"]:
                    return
                if what.startswith("step:") and what[5:] in {**st["steps"], **{w["step_id"]: 1 for w in st["waiting"]}}:
                    return
        except Exception:  # noqa: BLE001 - no worker polling yet
            pass
        await asyncio.sleep(0.5)
    raise SystemExit(f"timed out waiting for {what}")


def execs(wid: str) -> None:
    store = open_store(os.environ["TEMPORAL_STORE_PATH"])
    ex = {i.key: i.value["count"] for i in store.search((EXECUTIONS_NS, wid), limit=100)}
    print("   step executions:", json.dumps(dict(sorted(ex.items()))))


async def replay(wid: str) -> None:
    h = (await client()).get_workflow_handle(wid)
    hist = await h.fetch_history()
    await Replayer(workflows=[OrchestratorWorkflow]).replay_workflow(hist)
    print(f"   {G}replayed {len(hist.events)} history events through the workflow code: deterministic{R}")


async def runs(wid: str) -> None:
    c = await client()
    rows = [e async for e in c.list_workflows(f"WorkflowId = '{wid}'")]
    for e in sorted(rows, key=lambda e: e.start_time):
        print(f"   run {e.run_id[:13]}…  {e.status.name:<16} history events={e.history_length}")


if __name__ == "__main__":
    cmd, wid = sys.argv[1], sys.argv[2]
    if cmd == "show":
        asyncio.run(show(wid, sys.argv[3]))
    elif cmd == "pending":
        asyncio.run(pending(wid, sys.argv[3]))
    elif cmd == "wait":
        asyncio.run(wait(wid, sys.argv[3], float(sys.argv[4]) if len(sys.argv) > 4 else 120))
    elif cmd == "execs":
        execs(wid)
    elif cmd == "replay":
        asyncio.run(replay(wid))
    elif cmd == "runs":
        asyncio.run(runs(wid))
