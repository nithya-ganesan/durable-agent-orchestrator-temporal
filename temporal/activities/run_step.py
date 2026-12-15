"""Steps 5-6: run one step's sub-agent (or compensator) as a Temporal activity.

Mirrors `run_step` in src/durable_orchestrator/graph.py minus the gates, which are workflow code on
Temporal. The sub-agent (subagent.run_subagent), the registry tools, the idempotency-key scheme and
the fault hooks are reused unchanged; the key uses the workflow ID where LangGraph uses the thread ID.

Error mapping:
* TransientInfraError (and any other exception) -> retried by the activity RetryPolicy.
* StepFailure -> ApplicationError(type="StepFailure", non_retryable=True) -> saga.
"""

from __future__ import annotations

import contextvars
import threading
from typing import Any

from langgraph.store.base import BaseStore
from temporalio import activity
from temporalio.exceptions import ApplicationError

from durable_orchestrator.context import StepContext
from durable_orchestrator.errors import StepFailure
from durable_orchestrator.registry import Registry, load_registry
from durable_orchestrator.subagent import run_subagent
from durable_orchestrator.timeutil import iso, utcnow

from ..store import open_store
from .plan import plan_activity

EXECUTIONS_NS = "demo_executions"  # same namespace as graph.py, so the same inspection works


def count_execution(store: BaseStore, workflow_id: str, step_key: str) -> int:
    """Demo instrumentation: how many times has this step's code actually executed?"""
    ns = (EXECUTIONS_NS, workflow_id)
    item = store.get(ns, step_key)
    n = (item.value["count"] if item else 0) + 1
    store.put(ns, step_key, {"count": n, "last_started_at": iso(utcnow())})
    return n


class _Heartbeat:
    """Heartbeat from a side thread while the (synchronous) sub-agent runs, so a dead worker is
    detected after heartbeat_timeout instead of start_to_close_timeout."""

    def __init__(self, every: float):
        self.every = every
        self.stop = threading.Event()
        self.ctx = contextvars.copy_context()

    def _beat(self) -> None:
        while not self.stop.wait(self.every):
            try:
                self.ctx.run(activity.heartbeat)
            except Exception:  # noqa: BLE001 - never let a heartbeat failure break the step
                return

    def __enter__(self):
        if self.every > 0:
            threading.Thread(target=self._beat, daemon=True).start()
        return self

    def __exit__(self, *exc):
        self.stop.set()


class OrchestratorActivities:
    """Holds the registry and the app store; its bound methods are registered on the worker."""

    def __init__(self, registry: Registry | None = None, store: BaseStore | None = None, heartbeat_every: float = 2.0):
        self.registry = registry or load_registry()
        self.store = store if store is not None else open_store(None)
        self.heartbeat_every = heartbeat_every

    @activity.defn(name="plan")
    def plan(self, inp: dict[str, Any]) -> dict[str, Any]:
        return plan_activity(self.registry, inp)

    @activity.defn(name="run_step")
    def run_step(self, task: dict[str, Any]) -> dict[str, Any]:
        return self._execute(task)

    @activity.defn(name="compensate")
    def compensate(self, task: dict[str, Any]) -> dict[str, Any]:
        return self._execute(task)

    def _execute(self, task: dict[str, Any]) -> dict[str, Any]:
        info = activity.info()
        workflow_id = info.workflow_id
        step, mode = task["step"], task["mode"]
        forward = mode == "forward"
        agent = self.registry.agents[step["id"] if forward else step["compensated_by"]]
        step_key = step["id"] if forward else f"undo:{step['id']}"
        attempt = count_execution(self.store, workflow_id, step_key)
        started_at = iso(utcnow())
        ctx = StepContext(
            thread_id=workflow_id,
            step_id=step["id"],
            step_key=step_key,
            agent_id=agent.id,
            params=task["params"],
            artifacts=task["artifacts"],
            faults=task["faults"],
            store=self.store,
        )
        meta = {
            "agent": agent.id,
            "kind": agent.kind,
            "mode": mode,
            "attempt": attempt,
            "activity_attempt": info.attempt,
            "started_at": started_at,
        }
        try:
            with _Heartbeat(self.heartbeat_every):
                out = run_subagent(agent, self.registry, ctx)
        except StepFailure as e:
            raise ApplicationError(
                str(e), {**meta, "finished_at": iso(utcnow())}, type="StepFailure", non_retryable=True
            ) from e
        payload: dict[str, Any] = {}
        for r in out["tool_results"].values():
            if isinstance(r, dict):
                payload.update({k: v for k, v in r.items() if k != "idempotent_replay"})
        return {
            "status": "succeeded",
            "artifacts": {a: payload for a in step["provides"]} if forward else {},
            "summary": out["summary"],
            "tool_results": out["tool_results"],
            **meta,
            "finished_at": iso(utcnow()),
        }
