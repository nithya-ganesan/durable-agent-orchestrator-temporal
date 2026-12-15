"""Final status and report. Pure function shared by the LangGraph `finalize` node and the Temporal
workflow (temporal/workflows/orchestrator.py), so both runtimes report the same way."""

from __future__ import annotations

from typing import Any

from .saga import compensation_blocked, compensation_stack


def build_report(plan: dict[str, Any], results: dict[str, Any], comps: dict[str, Any]) -> dict[str, Any]:
    failed = [s for s, r in results.items() if r["status"] == "failed"]
    if not failed and all(results.get(s, {}).get("status") == "succeeded" for s in plan["steps"]):
        status = "succeeded"
    elif compensation_blocked(comps):
        status = "compensation_failed"
    elif failed and comps and all(s in comps for s in compensation_stack(plan, results)):
        status = "rolled_back"
    else:
        status = "failed"
    return {
        "status": status,
        "goal": plan["goal"],
        "target": plan["target"],
        "failed_steps": {s: results[s].get("error") for s in failed},
        "steps": [
            {
                "id": s,
                "status": results.get(s, {}).get("status", "not_run"),
                "round": results.get(s, {}).get("round"),
                "attempt": results.get(s, {}).get("attempt"),
            }
            for layer in plan["layers"]
            for s in layer
        ],
        "compensations": [
            {"undo": s, "agent": c["agent"], "status": c["status"], "tool_results": c.get("tool_results")}
            for s, c in comps.items()
        ],
    }
