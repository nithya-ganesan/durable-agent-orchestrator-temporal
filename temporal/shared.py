"""Types and settings shared by the workflow, the activities, the worker and the CLI.

Kept free of heavy imports so the workflow sandbox can pass it through cheaply.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio.common import RetryPolicy

TASK_QUEUE = os.environ.get("TEMPORAL_TASK_QUEUE", "durable-orchestrator")
TEMPORAL_ADDRESS = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
TEMPORAL_NAMESPACE = os.environ.get("TEMPORAL_NAMESPACE", "default")
WORKFLOW_NAME = "OrchestratorWorkflow"

# Same budget as the LangGraph node RetryPolicy(max_attempts=3, initial_interval=0.5, backoff_factor=2.0).
# StepFailure is a business failure: never retried, it goes straight to the saga.
STEP_RETRY = RetryPolicy(
    maximum_attempts=3,
    initial_interval=timedelta(seconds=0.5),
    backoff_coefficient=2.0,
    non_retryable_error_types=["StepFailure", "PlanningError"],
)
STEP_START_TO_CLOSE = timedelta(minutes=10)
# The activities heartbeat every couple of seconds, so a hard-killed worker is detected after this.
STEP_HEARTBEAT = timedelta(seconds=float(os.environ.get("TEMPORAL_HEARTBEAT_TIMEOUT", "10")))
PLAN_START_TO_CLOSE = timedelta(minutes=2)


@dataclass
class OrchestratorInput:
    """Same input as the LangGraph graph ({goal, target, params, faults}) plus two Temporal-only fields."""

    goal: str = ""
    target: str | None = None
    params: dict[str, Any] = field(default_factory=dict)
    faults: dict[str, Any] = field(default_factory=dict)
    # Continue-As-New after this many dispatch waves in one run (demo/test hook). The workflow also
    # continues as new whenever the server suggests it (history size / event count).
    max_rounds_per_run: int | None = None
    # State carried across Continue-As-New. None for a fresh run.
    carried: dict[str, Any] | None = None
