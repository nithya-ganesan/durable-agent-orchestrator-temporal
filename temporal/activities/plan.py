"""Steps 2-3: load the registry and plan, inside an activity so the workflow does no file I/O.

The planner may call an LLM (PLANNER_MODEL), which is another reason it is an activity. Its result
is recorded in history, so replay never re-plans.
"""

from __future__ import annotations

from typing import Any

from temporalio.exceptions import ApplicationError

from durable_orchestrator.planner import PlanningError, build_plan
from durable_orchestrator.registry import Registry
from durable_orchestrator.timeutil import parse_ts


def plan_activity(registry: Registry, inp: dict[str, Any]) -> dict[str, Any]:
    try:
        return build_plan(
            registry,
            goal=inp.get("goal", ""),
            target=inp.get("target"),
            params=inp.get("params", {}),
            # workflow.now(), so timer wake_at follows workflow time (and the time-skipping test clock).
            now=parse_ts(inp["now"]),
        )
    except PlanningError as e:
        raise ApplicationError(str(e), type="PlanningError", non_retryable=True) from e

