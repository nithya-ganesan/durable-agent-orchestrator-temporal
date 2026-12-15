"""OrchestratorWorkflow: the LangGraph orchestrator graph, rewritten as Temporal workflow code.

    plan activity -> ready-step loop (activities + gates in parallel) -> saga (if a step failed) -> report

Mapping to the LangGraph runtime (numbers are the steps in docs/exploration/workflow-steps-temporal.svg):

 1 start          client.start_workflow(OrchestratorWorkflow.run, OrchestratorInput, id="upgrade-...")
 2-3 plan         `plan` activity -> registry + planner.build_plan(), recorded in history
 4 dispatch       plain loop: start every ready step, workflow.wait(FIRST_COMPLETED), repeat
 5-6 run step     `run_step` activity -> subagent.run_subagent() with idempotent tools
 7 checkpoints    automatic: Temporal event history; state is instance attributes, rebuilt by replay
 8 retries        activity RetryPolicy; StepFailure is a non-retryable ApplicationError
 9 approval gate  @workflow.update approve (+ validator) and wait_condition
10 timer gate     wait_condition(timeout=wake_at - now); override_timer / cancel_timer signals
11 waker + cron   gone: the server fires the timer
12 crash/resume   automatic: another worker replays history; only unfinished activities re-run
13 saga           compensation activities in reverse completion order (saga.compensation_stack)
14 report         report.build_report(), returned and exposed by the `report` query
16 continue-as-new when the server suggests it (or after max_rounds_per_run waves)

Workflow code must be deterministic: no I/O, wall clock or randomness here. Time is workflow.now().
"""

from __future__ import annotations

import asyncio
import dataclasses
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from durable_orchestrator.report import build_report
    from durable_orchestrator.saga import compensation_stack
    from durable_orchestrator.timeutil import parse_ts
    from temporal.shared import (
        PLAN_START_TO_CLOSE,
        STEP_HEARTBEAT,
        STEP_RETRY,
        STEP_START_TO_CLOSE,
        WORKFLOW_NAME,
        OrchestratorInput,
    )


def _failure(err: ActivityError) -> dict[str, Any]:
    """Turn an activity failure into a failed step result (the saga input)."""
    cause = err.cause
    details: dict[str, Any] = {}
    if isinstance(cause, ApplicationError) and cause.details and isinstance(cause.details[0], dict):
        details = dict(cause.details[0])
    if isinstance(cause, ApplicationError) and cause.type == "StepFailure":
        failure_type = "StepFailure"
    else:
        # Retries exhausted (or a timeout). LangGraph would leave the thread errored for a manual
        # resume; here the step counts as failed so the saga can unwind it.
        failure_type = "RetriesExhausted"
    message = getattr(cause, "message", None) or str(cause or err)
    return {**details, "status": "failed", "error": message, "failure_type": failure_type}


@workflow.defn(name=WORKFLOW_NAME)
class OrchestratorWorkflow:
    @workflow.init
    def __init__(self, inp: OrchestratorInput) -> None:
        c = inp.carried or {}
        self.plan: dict[str, Any] | None = c.get("plan")
        self.results: dict[str, Any] = c.get("results", {})
        self.compensations: dict[str, Any] = c.get("compensations", {})
        self.events: list[dict[str, Any]] = c.get("events", [])
        self.round: int = c.get("round", 0)
        self.decisions: dict[str, dict[str, Any]] = c.get("decisions", {})
        self.timer_actions: dict[str, dict[str, Any]] = c.get("timer_actions", {})
        self.run_number: int = c.get("run_number", 0) + 1
        self.status: str = c.get("status", "planning")
        self.waiting: dict[str, dict[str, Any]] = {}
        self.report: dict[str, Any] | None = None
        self.params: dict[str, Any] = inp.params
        self.faults: dict[str, Any] = inp.faults

    # ------------------------------------------------------------------ main loop
    @workflow.run
    async def run(self, inp: OrchestratorInput) -> dict[str, Any]:
        if self.plan is None:
            try:
                self.plan = await workflow.execute_activity(
                    "plan",
                    {"goal": inp.goal, "target": inp.target, "params": inp.params, "now": workflow.now().isoformat()},
                    start_to_close_timeout=PLAN_START_TO_CLOSE,
                    retry_policy=STEP_RETRY,
                )
            except ActivityError as e:
                error = _failure(e)["error"]
                self._event("plan", "planning_failed", error=error)
                self.status = "failed"
                self.report = {"status": "failed", "error": error}
                return self.report
            self.status = "running"
            self._event("plan", "planned", target=self.plan["target"], planner=self.plan["planner"], layers=self.plan["layers"])

        rounds_this_run = 0
        inflight: dict[str, asyncio.Task] = {}
        failing = self._any_failed()
        while True:
            if not failing:
                ready = self._ready(inflight)
                if ready and not inflight and self._continue_as_new_due(inp, rounds_this_run):
                    await workflow.wait_condition(workflow.all_handlers_finished)
                    self._event("continue_as_new", "continue_as_new", run=self.run_number)
                    workflow.continue_as_new(dataclasses.replace(inp, carried=self._carry()))
                if ready:
                    self.round += 1
                    rounds_this_run += 1
                    for step in ready:
                        inflight[step["id"]] = asyncio.create_task(self._forward(step, self.round))
            if not inflight:
                break
            await workflow.wait(list(inflight.values()), return_when=asyncio.FIRST_COMPLETED)
            for step_id in [s for s, t in inflight.items() if t.done()]:
                res = inflight.pop(step_id).result()
                self.results[step_id] = res
                self._event(step_id, res["status"], attempt=res.get("attempt"), error=res.get("error"))
            if not failing and self._any_failed():
                # Stop forward work. Gates still waiting are cancelled; activities already running are
                # left to finish so any side effects they commit are known to the saga.
                failing = True
                for step_id, task in inflight.items():
                    if self.plan["steps"][step_id]["kind"] == "gate":
                        task.cancel()

        if failing:
            self.status = "compensating"
            await self._compensate_all()
        self.report = build_report(self.plan, self.results, self.compensations)
        self.status = self.report["status"]
        self._event("finalize", self.status)
        return self.report

    def _ready(self, inflight: dict[str, asyncio.Task]) -> list[dict[str, Any]]:
        return [
            s
            for s in self.plan["steps"].values()
            if s["id"] not in self.results
            and s["id"] not in inflight
            and all(self.results.get(d, {}).get("status") == "succeeded" for d in s["deps"])
        ]

    def _any_failed(self) -> bool:
        return any(r["status"] == "failed" for r in self.results.values())

    def _continue_as_new_due(self, inp: OrchestratorInput, rounds_this_run: int) -> bool:
        if workflow.info().is_continue_as_new_suggested():
            return True
        return bool(inp.max_rounds_per_run) and rounds_this_run >= inp.max_rounds_per_run

    def _carry(self) -> dict[str, Any]:
        return {
            "plan": self.plan,
            "results": self.results,
            "compensations": self.compensations,
            "events": self.events[-200:],
            "round": self.round,
            "decisions": self.decisions,
            "timer_actions": self.timer_actions,
            "run_number": self.run_number,
            "status": self.status,
        }

    def _artifacts(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for r in self.results.values():
            if r["status"] == "succeeded":
                out.update(r.get("artifacts", {}))
        return out

    def _event(self, step: str, event: str, **detail: Any) -> None:
        self.events.append({"ts": workflow.now().isoformat(), "round": self.round, "step": step, "event": event, **detail})

    # ------------------------------------------------------------------ steps
    async def _forward(self, step: dict[str, Any], round_: int) -> dict[str, Any]:
        try:
            if step["kind"] == "gate":
                res = await self._gate(step)
            else:
                res = await self._activity("run_step", "forward", step)
        except asyncio.CancelledError:
            res = {"status": "cancelled", "error": "cancelled: another step failed"}
        res.setdefault("agent", step["id"])
        res.setdefault("kind", step["kind"])
        res.update(mode="forward", round=round_, finished_at=res.get("finished_at") or workflow.now().isoformat())
        return res

    async def _activity(self, name: str, mode: str, step: dict[str, Any]) -> dict[str, Any]:
        task = {
            "mode": mode,
            "step": step,
            "round": self.round,
            "params": self.params,
            "faults": self.faults,
            "artifacts": self._artifacts(),
        }
        try:
            return await workflow.execute_activity(
                name,
                task,
                start_to_close_timeout=STEP_START_TO_CLOSE,
                heartbeat_timeout=STEP_HEARTBEAT,
                retry_policy=STEP_RETRY,
                summary=f"{mode} {step['id']}",
            )
        except ActivityError as e:
            return _failure(e)

    async def _compensate_all(self) -> None:
        for step_id in compensation_stack(self.plan, self.results):
            if step_id in self.compensations:
                continue
            step = self.plan["steps"][step_id]
            self.round += 1
            res = await self._activity("compensate", "compensate", step)
            res.setdefault("agent", step["compensated_by"])
            res.update(mode="compensate", round=self.round)
            self.compensations[step_id] = res
            self._event(f"undo:{step_id}", "compensation_" + res["status"], attempt=res.get("attempt"), error=res.get("error"))
            if res["status"] == "failed":
                break  # a human takes over: inspect, signal or Reset from the Web UI

    # ------------------------------------------------------------------ gates
    async def _gate(self, step: dict[str, Any]) -> dict[str, Any]:
        if step["gate"]["type"] == "approval":
            return await self._approval(step)
        return await self._timer(step)

    async def _approval(self, step: dict[str, Any]) -> dict[str, Any]:
        sid, gate = step["id"], step["gate"]
        self.waiting[sid] = {
            "type": "approval",
            "step_id": sid,
            "prompt": gate.get("prompt", f"Approve {sid}?"),
            "approver_role": gate.get("approver_role"),
            "evidence": sorted(self._artifacts()),
            "since": workflow.now().isoformat(),
        }
        try:
            await workflow.wait_condition(lambda: sid in self.decisions)
        finally:
            self.waiting.pop(sid, None)
        d = self.decisions[sid]
        if not d["approved"]:
            return {"status": "failed", "error": f"{sid} rejected by {d.get('approver') or 'unknown'}: {d.get('comment') or ''}"}
        payload = {"approved": True, "approver": d.get("approver"), "comment": d.get("comment"), "decided_at": d["decided_at"]}
        return self._gate_passed(step, payload)

    async def _timer(self, step: dict[str, Any]) -> dict[str, Any]:
        sid, gate = step["id"], step["gate"]
        self.waiting[sid] = {"type": "timer", "step_id": sid, "wake_at": gate["wake_at"], "since": workflow.now().isoformat()}
        remaining = (parse_ts(gate["wake_at"]) - workflow.now()).total_seconds()
        try:
            if remaining > 0 and sid not in self.timer_actions:
                await workflow.wait_condition(
                    lambda: sid in self.timer_actions, timeout=remaining, timeout_summary=f"{sid} wake_at"
                )
        except asyncio.TimeoutError:
            pass  # wake_at reached: the window is open
        finally:
            self.waiting.pop(sid, None)
        action = self.timer_actions.get(sid)
        if action and action["action"] == "cancel":
            return {"status": "failed", "error": f"{sid} wait cancelled by {action.get('by') or 'unknown'}"}
        if action and action["action"] == "override":
            payload = {"opened_at": action["at"], "opened_by": action.get("by"), "override": True}
        else:
            payload = {"opened_at": workflow.now().isoformat(), "opened_by": "timer", "override": False}
        return self._gate_passed(step, payload)

    def _gate_passed(self, step: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
        return {
            "status": "succeeded",
            "artifacts": {a: payload for a in step["provides"]},
            "summary": f"gate {step['gate']['type']} passed",
            "tool_results": {},
            "attempt": 1,
        }

    def _gate_step(self, step_id: str | None, gate_type: str, *, waiting_only: bool) -> str:
        """Resolve the target gate: an explicit step_id, or the only gate of that type."""
        if not self.plan:
            raise ValueError("The workflow has not planned yet")
        gates = [s["id"] for s in self.plan["steps"].values() if s["kind"] == "gate" and s["gate"]["type"] == gate_type]
        if waiting_only:
            gates = [g for g in gates if g in self.waiting]
        if step_id is None:
            if len(gates) != 1:
                raise ValueError(f"Pass step_id; {gate_type} gates{' waiting' if waiting_only else ''}: {gates}")
            return gates[0]
        if step_id not in gates:
            raise ValueError(f"{step_id!r} is not a{' waiting' if waiting_only else ''} {gate_type} gate; candidates: {gates}")
        return step_id

    # ------------------------------------------------------------------ handlers
    @workflow.update
    def approve(self, decision: dict[str, Any]) -> dict[str, Any]:
        """{"step_id": optional, "approved": bool, "approver": str, "comment": str}"""
        sid = self._gate_step(decision.get("step_id"), "approval", waiting_only=True)
        self.decisions[sid] = {
            "approved": decision["approved"],
            "approver": decision.get("approver"),
            "comment": decision.get("comment"),
            "decided_at": workflow.now().isoformat(),
        }
        return {"step_id": sid, "approved": decision["approved"]}

    @approve.validator
    def _validate_approve(self, decision: dict[str, Any]) -> None:
        # A rejected update leaves no trace in history and the gate keeps waiting
        # (LangGraph re-asks with a new interrupt instead).
        if not isinstance(decision, dict) or not isinstance(decision.get("approved"), bool):
            raise ValueError(f"Invalid approval {decision!r}: 'approved' must be true or false")
        sid = self._gate_step(decision.get("step_id"), "approval", waiting_only=True)
        if sid in self.decisions:
            raise ValueError(f"{sid} is already decided")

    @workflow.signal
    def override_timer(self, request: dict[str, Any] | None = None) -> None:
        """Open a timer gate early: {"step_id": optional, "by": str}"""
        self._timer_action("override", request or {})

    @workflow.signal
    def cancel_timer(self, request: dict[str, Any] | None = None) -> None:
        """Abandon a timer wait; the step fails and the saga runs: {"step_id": optional, "by": str}"""
        self._timer_action("cancel", request or {})

    def _timer_action(self, action: str, request: dict[str, Any]) -> None:
        try:
            sid = self._gate_step(request.get("step_id"), "timer", waiting_only=False)
        except ValueError as e:
            workflow.logger.warning("Ignoring %s_timer signal: %s", action, e)
            return
        if sid in self.timer_actions or sid in self.results:
            workflow.logger.warning("Ignoring %s_timer signal: %s already resolved", action, sid)
            return
        self.timer_actions[sid] = {"action": action, "by": request.get("by"), "at": workflow.now().isoformat()}

    @workflow.query(name="status")
    def status_view(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "run_number": self.run_number,
            "round": self.round,
            "target": (self.plan or {}).get("target"),
            "layers": (self.plan or {}).get("layers"),
            "waiting": list(self.waiting.values()),
            "steps": {s: r["status"] for s, r in self.results.items()},
            "compensations": {s: c["status"] for s, c in self.compensations.items()},
            "report": self.report,
        }

    @workflow.query
    def state(self) -> dict[str, Any]:
        return {**self._carry(), "events": self.events, "report": self.report}

    @workflow.query(name="report")
    def report_query(self) -> dict[str, Any] | None:
        return self.report
