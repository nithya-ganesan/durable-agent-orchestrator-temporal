"""Temporal runtime scenarios, mirroring tests/test_scenarios.py for the LangGraph runtime.

Uses temporalio.testing.WorkflowEnvironment.start_time_skipping(): the 10-day maintenance timer
elapses instantly whenever the test waits on a result or calls env.sleep().
"""

import os

os.environ.setdefault("MOCK_LATENCY_SCALE", "0.1")
os.environ.pop("SUBAGENT_MODEL", None)
os.environ.pop("PLANNER_MODEL", None)

import asyncio
import uuid
from datetime import timedelta

import pytest
import pytest_asyncio
from langgraph.store.memory import InMemoryStore
from temporalio.client import WorkflowUpdateFailedError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer

from mock_platform.infra import CLUSTERS, LEDGER
from temporal.activities.run_step import EXECUTIONS_NS
from temporal.shared import OrchestratorInput
from temporal.worker import build_worker
from temporal.workflows.orchestrator import OrchestratorWorkflow

UPGRADE = dict(
    goal="Upgrade the AI platform cluster to 1.9.0",
    params={"cluster_id": "c1", "target_version": "1.9.0", "maintenance_window_delay": "10d"},
)
pytestmark = pytest.mark.asyncio(loop_scope="module")
APPROVAL, TIMER = "P4a_change_approval", "P4b_maintenance_window"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def env():
    async with await WorkflowEnvironment.start_time_skipping() as e:
        yield e


@pytest.fixture
def store():
    return InMemoryStore()


@pytest_asyncio.fixture(loop_scope="module")
async def worker(env, store):
    tq = f"tq-{uuid.uuid4().hex[:8]}"
    async with build_worker(env.client, store, task_queue=tq, heartbeat_every=0.5) as w:
        yield w


async def start(env, worker, wid, **kw):
    inp = OrchestratorInput(**{**UPGRADE, **kw})
    return await env.client.start_workflow(OrchestratorWorkflow.run, inp, id=wid, task_queue=worker.task_queue)


async def wait_for(handle, pred, timeout=30.0):
    """Poll the status query (real time) until pred(status) holds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        st = await handle.query(OrchestratorWorkflow.status_view)
        if pred(st):
            return st
        if loop.time() > deadline:
            raise AssertionError(f"timed out; last status {st}")
        await asyncio.sleep(0.1)


def waiting(*step_ids):
    return lambda st: sorted(w["step_id"] for w in st["waiting"]) == sorted(step_ids)


async def approve(handle, approved=True, step=None, **extra):
    d = {"approved": approved, "approver": "cab", **extra}
    if step:
        d["step_id"] = step
    return await handle.execute_update(OrchestratorWorkflow.approve, d)


def executions(store, wid):
    return {i.key: i.value["count"] for i in store.search((EXECUTIONS_NS, wid), limit=100)}


def ledger(store, wid):
    return {i.key.split("/")[-1]: i.value for i in store.search(LEDGER, filter={"thread_id": wid}, limit=100)}


def cluster(store, cid="c1"):
    return store.get(CLUSTERS, cid).value


async def test_happy_path_gates_in_parallel_and_timer_fires(env, worker, store):
    h = await start(env, worker, "t-happy")
    st = await wait_for(h, waiting(APPROVAL, TIMER))
    assert st["steps"] == {s: "succeeded" for s in ["P0_discovery", "P1_precheck", "P2_backup_verify", "P3_prepare_stage"]}

    assert await approve(h) == {"step_id": APPROVAL, "approved": True}
    await wait_for(h, waiting(TIMER))
    report = await h.result()  # time skipping fires the 10-day timer
    assert report["status"] == "succeeded"
    assert cluster(store)["version"] == "1.9.0"
    ex = executions(store, "t-happy")
    assert all(ex[s] == 1 for s in ["P0_discovery", "P1_precheck", "P2_backup_verify", "P3_prepare_stage", "P5_upgrade"])
    state = await h.query(OrchestratorWorkflow.state)
    assert state["results"][TIMER]["artifacts"]["window.open"]["opened_by"] == "timer"


async def test_timer_early_keeps_waiting_then_opens_when_due(env, worker, store):
    h = await start(env, worker, "t-early")
    await wait_for(h, waiting(APPROVAL, TIMER))
    await approve(h)
    await env.sleep(timedelta(days=5))
    st = await wait_for(h, waiting(TIMER))
    assert TIMER not in st["steps"], "5 of 10 days elapsed: the timer must still be waiting"
    await env.sleep(timedelta(days=5, minutes=1))
    assert (await h.result())["status"] == "succeeded"


async def test_override_timer_opens_window_early(env, worker, store):
    h = await start(env, worker, "t-override")
    await wait_for(h, waiting(APPROVAL, TIMER))
    await h.signal(OrchestratorWorkflow.override_timer, {"by": "oncall"})
    await wait_for(h, waiting(APPROVAL))
    await approve(h)
    report = await h.result()
    assert report["status"] == "succeeded"
    window = (await h.query(OrchestratorWorkflow.state))["results"][TIMER]["artifacts"]["window.open"]
    assert window["override"] is True and window["opened_by"] == "oncall"


async def test_invalid_approval_is_rejected_and_gate_keeps_waiting(env, worker, store):
    h = await start(env, worker, "t-invalid")
    with pytest.raises(WorkflowUpdateFailedError):  # validator: no approval gate waiting yet
        await approve(h)
    await wait_for(h, waiting(APPROVAL, TIMER))
    with pytest.raises(WorkflowUpdateFailedError, match="Workflow update failed"):
        await h.execute_update(OrchestratorWorkflow.approve, {"approved": "yes"})
    with pytest.raises(WorkflowUpdateFailedError):
        await approve(h, step="P3_prepare_stage")
    st = await wait_for(h, waiting(APPROVAL, TIMER))
    assert APPROVAL not in st["steps"]
    # rejected updates are not written to history
    history = await h.fetch_history()
    assert not any(e.HasField("workflow_execution_update_accepted_event_attributes") for e in history.events)
    await approve(h)
    assert (await h.result())["status"] == "succeeded"


async def test_rejection_cancels_parallel_wait_and_rolls_back(env, worker, store):
    h = await start(env, worker, "t-reject")
    await wait_for(h, waiting(APPROVAL, TIMER))
    await approve(h, approved=False, comment="freeze")
    report = await h.result()
    assert report["status"] == "rolled_back"
    assert "rejected by cab: freeze" in report["failed_steps"][APPROVAL]
    assert [c["undo"] for c in report["compensations"]] == ["P3_prepare_stage"]
    steps = {s["id"]: s["status"] for s in report["steps"]}
    assert steps[TIMER] == "cancelled", "the parallel timer gate is cancelled automatically"
    assert cluster(store)["staged_bundle"] is None


async def test_cancel_timer_fails_step_and_rolls_back(env, worker, store):
    h = await start(env, worker, "t-cancel")
    await wait_for(h, waiting(APPROVAL, TIMER))
    await h.signal(OrchestratorWorkflow.cancel_timer, {"step_id": TIMER, "by": "cab"})
    report = await h.result()
    assert report["status"] == "rolled_back"
    assert "wait cancelled by cab" in report["failed_steps"][TIMER]
    assert {s["id"]: s["status"] for s in report["steps"]}[APPROVAL] == "cancelled"
    assert [c["undo"] for c in report["compensations"]] == ["P3_prepare_stage"]


async def test_failed_upgrade_runs_saga_compensation(env, worker, store):
    h = await start(env, worker, "t-saga", faults={"fail": {"tool": "platform_upgrade_workers"}})
    await wait_for(h, waiting(APPROVAL, TIMER))
    await approve(h)
    report = await h.result()
    assert report["status"] == "rolled_back"
    assert [c["agent"] for c in report["compensations"]] == ["C5_rollback", "C3_unstage"]
    c = cluster(store)
    assert c["version"] == "1.8.2" and c["health"] == "green" and c["staged_bundle"] is None
    assert all(n["version"] == "1.8.2" for n in c["nodes"])
    assert {s["id"]: s["status"] for s in report["steps"]}["P6_verify_health"] == "not_run"
    assert executions(store, "t-saga")["P5_upgrade"] == 1, "StepFailure is non-retryable"


async def test_compensation_failure_stops_the_saga(env, worker, store):
    faults = {
        "fail": {"tool": "platform_upgrade_workers"},
        "lose_response": {"tool": "platform_restore_snapshot", "times": 99},
    }
    h = await start(env, worker, "t-compfail", faults=faults)
    await wait_for(h, waiting(APPROVAL, TIMER))
    await approve(h)
    report = await h.result()
    assert report["status"] == "compensation_failed"
    assert [(c["agent"], c["status"]) for c in report["compensations"]] == [("C5_rollback", "failed")]
    assert executions(store, "t-compfail")["undo:P5_upgrade"] == 3, "retried up to maximum_attempts"
    assert "undo:P3_prepare_stage" not in executions(store, "t-compfail"), "C3 must not run after C5 failed"


async def test_lost_response_is_retried_idempotently(env, worker, store):
    h = await start(env, worker, "t-lost", faults={"lose_response": {"tool": "platform_upgrade_control_plane", "times": 1}})
    await wait_for(h, waiting(APPROVAL, TIMER))
    await approve(h)
    assert (await h.result())["status"] == "succeeded"
    assert executions(store, "t-lost")["P5_upgrade"] == 2
    entry = ledger(store, "t-lost")["upgrade_control_plane"]
    assert entry["requests"] == 2 and entry["applied"] == 1
    assert ledger(store, "t-lost")["drain_nodes"]["requests"] == 2


async def test_second_use_case_same_workflow(env, worker, store):
    h = await start(env, worker, "t-certs", goal="rotate the TLS certificates", params={"cluster_id": "c2"})
    await wait_for(h, waiting("CR2_rotation_approval"))
    await approve(h)
    assert (await h.result())["status"] == "succeeded"
    assert cluster(store, "c2")["certs"]["previous"] == "certs-2025-q1"


async def test_planning_error_fails_cleanly(env, worker, store):
    h = await start(env, worker, "t-plan-err", params={"cluster_id": "x"})
    report = await h.result()
    assert report["status"] == "failed" and "needs params" in report["error"]


async def test_crash_mid_activity_then_worker_restart_and_replay(env, store):
    tq = f"tq-{uuid.uuid4().hex[:8]}"
    faults = {"kill": {"step": "P2_backup_verify", "before_tool": "platform_record_known_good"}}
    # No sticky cache on worker 1: the time-skipping test server never times out a dead worker's
    # sticky queue, so tasks must go to the shared queue (the dev server handles this itself; see e2e).
    async with build_worker(env.client, store, task_queue=tq, heartbeat_every=0.5, max_cached_workflows=0):
        h = await env.client.start_workflow(
            OrchestratorWorkflow.run, OrchestratorInput(**UPGRADE, faults=faults), id="t-kill", task_queue=tq
        )
        await wait_for(h, waiting(APPROVAL, TIMER))
    # The crash was retried as an activity attempt; the parallel P1 did not re-run.
    ex = executions(store, "t-kill")
    assert ex["P1_precheck"] == 1 and ex["P2_backup_verify"] == 2
    snap = ledger(store, "t-kill")["take_snapshot"]
    assert snap["requests"] == 2 and snap["applied"] == 1
    assert sum(s["kind"] == "pre-upgrade" for s in cluster(store)["snapshots"]) == 1

    # Worker 1 is gone. A fresh worker picks the workflow up by replaying history.
    async with build_worker(env.client, store, task_queue=tq, heartbeat_every=0.5):
        await approve(h)
        assert (await h.result())["status"] == "succeeded"
    ex = executions(store, "t-kill")
    assert all(ex[s] == 1 for s in ["P0_discovery", "P1_precheck", "P3_prepare_stage", "P5_upgrade", "P6_verify_health"])

    # The recorded history replays deterministically against the current workflow code.
    await Replayer(workflows=[OrchestratorWorkflow]).replay_workflow(await h.fetch_history())


async def test_continue_as_new_carries_state(env, worker, store):
    h = await start(env, worker, "t-can", max_rounds_per_run=2)
    st = await wait_for(h, waiting(APPROVAL, TIMER))
    assert st["run_number"] >= 2
    await approve(h)
    report = await h.result()  # follows the Continue-As-New chain
    assert report["status"] == "succeeded"
    st = await h.query(OrchestratorWorkflow.status_view)
    assert st["run_number"] >= 3
    assert executions(store, "t-can")["P0_discovery"] == 1, "carried results are not re-run"
