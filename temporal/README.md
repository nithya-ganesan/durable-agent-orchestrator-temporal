# Temporal runtime

The same orchestrator as `src/durable_orchestrator/`, running on [Temporal](https://temporal.io) instead of LangGraph + Agent Server. Both runtimes live side by side: the registry (`registry/agents.yaml`), planner, sub-agents, idempotent tools, mock platform, fault hooks, saga ordering and report builder are shared. Only the orchestration layer is new.

It implements the proposed design in [`docs/exploration/`](../docs/exploration/README.md) (`workflow-steps-temporal.svg`, `architecture-temporal.svg`, `temporal-at-scale-research.md`). Where the code differs from those diagrams is listed under [Deviations from the proposed design](#deviations-from-the-proposed-design).

```
temporal/
  workflows/orchestrator.py   OrchestratorWorkflow: ready-step loop, approval + timer gates, saga, Continue-As-New
  activities/plan.py          plan activity: registry + planner.build_plan()
  activities/run_step.py      run_step / compensate activities: sub-agent + idempotent tools, heartbeats
  shared.py                   task queue, RetryPolicy, timeouts, OrchestratorInput
  store.py                    app store (SQLite or in-memory LangGraph Store) for the ledger and mock platform
  worker.py                   worker process
  starter.py                  CLI: start, approve/reject, override-timer/cancel-timer, status, state, result
  e2e.py                      end-to-end scenarios against a running Temporal server
  docker-compose.yml          Temporal dev server (gRPC :7233, Web UI :8233)
tests/test_temporal.py        time-skipping tests mirroring tests/test_scenarios.py
```

## Running it

Requires Docker and [uv](https://docs.astral.sh/uv/). The ports don't clash with the LangGraph stack (`:8123`), so both can run at once.

```bash
uv sync --all-extras                                   # installs temporalio (the "temporal" extra)

# 1. Temporal dev server: gRPC on localhost:7233, Web UI on http://localhost:8233
docker compose -f temporal/docker-compose.yml up -d

# 2. A worker (leave it running; start more in other terminals to scale out)
uv run python -m temporal.worker

# 3. Start an upgrade and drive it
uv run python -m temporal.starter start "Upgrade the AI platform cluster to 1.9.0" --id upgrade-demo \
    -p cluster_id=c1 -p target_version=1.9.0 -p maintenance_window_delay=10d
uv run python -m temporal.starter status upgrade-demo           # both gates waiting in parallel
uv run python -m temporal.starter approve upgrade-demo --approver cab
uv run python -m temporal.starter override-timer upgrade-demo --by oncall   # or wait 10 days
uv run python -m temporal.starter result upgrade-demo           # report: succeeded

# 4. Tear down (add -v to wipe workflow history)
docker compose -f temporal/docker-compose.yml down
```

Other commands: `reject <id> --comment …`, `cancel-timer <id>`, `state <id>` (full state and event log), `start … --faults '{"fail": {"tool": "platform_upgrade_workers"}}'` (saga demo) and `start … --max-rounds-per-run 2` (Continue-As-New demo). `--step` picks a gate when more than one could match. Without the `--target` flag the goal text is routed to a goal like the LangGraph runtime does.

Settings come from the environment: `TEMPORAL_ADDRESS` (default `localhost:7233`), `TEMPORAL_NAMESPACE` (`default`), `TEMPORAL_TASK_QUEUE` (`durable-orchestrator`), `TEMPORAL_STORE_PATH` (worker app store, default `.temporal-demo/store.sqlite`), `TEMPORAL_HEARTBEAT_TIMEOUT` (seconds, default 10), plus the existing `MOCK_LATENCY_SCALE`, `SUBAGENT_MODEL`, `PLANNER_MODEL` and `LANGSMITH_*`.

### Tests

```bash
uv run pytest -q tests/test_temporal.py        # time-skipping test server, downloaded on first run
uv run python -m temporal.e2e                   # against the docker-compose server; spawns real worker processes
```

| Test (`tests/test_temporal.py`) | LangGraph counterpart |
|---|---|
| `test_happy_path_gates_in_parallel_and_timer_fires` | `test_parallel_gates_resume_independently` |
| `test_timer_early_keeps_waiting_then_opens_when_due` | early wake in the same test |
| `test_override_timer_opens_window_early` | timer `override` resume |
| `test_invalid_approval_is_rejected_and_gate_keeps_waiting` | invalid resume value re-asks |
| `test_rejection_cancels_parallel_wait_and_rolls_back` | `test_rejection_with_parallel_wait_cancelled` |
| `test_cancel_timer_fails_step_and_rolls_back` | timer `cancel` resume |
| `test_failed_upgrade_runs_saga_compensation` | `test_failed_upgrade_runs_saga_compensation` |
| `test_compensation_failure_stops_the_saga` | `compensation_failed` status |
| `test_lost_response_is_retried_idempotently` | `test_lost_response_is_retried_idempotently` |
| `test_second_use_case_same_workflow` | `test_second_use_case_same_orchestrator` |
| `test_planning_error_fails_cleanly` | planner error path |
| `test_crash_mid_activity_then_worker_restart_and_replay` | `test_kill_mid_node_resumes_without_rerunning_finished_parallel_step` |
| `test_continue_as_new_carries_state` | none (new) |

`temporal.e2e` runs five scenarios against the real server: gates with a real 5-second timer, override plus a validator rejection, saga, rejection, and a hard kill where the worker process dies with `os._exit(137)` inside P2 and a new worker process finishes the run. It ends by replaying the recorded history with `temporalio.worker.Replayer`.

## Step mapping

Numbers match `docs/exploration/workflow-steps-temporal.svg`.

| # | Step | Tag | Where it is |
|---|---|---|---|
| 1 | Start a run | changed | `starter.py start` → `client.start_workflow(..., id="upgrade-…")`. The workflow ID replaces the thread ID |
| 2 | Load the registry | same | `activities/run_step.py` `OrchestratorActivities` holds `load_registry()`; the `plan` activity uses it |
| 3 | Plan | same | `plan` activity → `activities/plan.py` → `planner.build_plan()`; the plan is recorded in history |
| 4 | Dispatch and route | changed | `OrchestratorWorkflow.run`: start every ready step, `workflow.wait(..., FIRST_COMPLETED)`, repeat |
| 5 | Run step → sub-agent | same | `run_step` activity → `subagent.run_subagent()` unchanged |
| 6 | Idempotent tool call | same | `StepContext(thread_id=workflow_id, …)`; same key scheme and mock-platform ledger |
| 7 | Checkpoint → history | automatic | No code. State is instance attributes on the workflow, rebuilt by replay |
| 8 | Retry transient errors | changed | `shared.STEP_RETRY` on every activity call; `StepFailure` → `ApplicationError(type="StepFailure", non_retryable=True)` |
| 9 | Approval gate | changed | `@workflow.update approve` + `@approve.validator` + `wait_condition` |
| 10 | Timer gate | changed | `wait_condition(..., timeout=wake_at - workflow.now())`; `override_timer` / `cancel_timer` signals |
| 11 | Waker resumes timers | gone | Not used by this runtime. `waker.py` and the cron scripts stay for the LangGraph runtime |
| 12 | Crash and resume | automatic | Heartbeats every 2 s (`heartbeat_timeout` 10 s) detect a dead worker; another worker replays and retries the in-flight activity |
| 13 | Saga compensation | changed | `_compensate_all()`: `compensate` activities in `saga.compensation_stack()` order, stop on first failure |
| 14 | Finalize and report | same | `report.build_report()` (shared with LangGraph `finalize`); returned by `run`, exposed by the `report` query |
| 15 | Trace and evaluate | changed | LangSmith tracing still works inside activities; Temporal Web UI on `:8233`. No OpenTelemetry interceptor |
| 16 | Continue-As-New | new | At a wave boundary with nothing in flight, when `is_continue_as_new_suggested()` or after `max_rounds_per_run` waves |

## Deviations from the proposed design

1. **App store is SQLite, not an app Postgres (step 6).** The worker keeps the idempotency ledger, mock platform state, fault markers and execution counts in a LangGraph `SqliteStore` (`TEMPORAL_STORE_PATH`), so `mock_platform` and `faults.py` run unchanged. Workers on different hosts would need a shared database; swap `store.open_store()` for a Postgres-backed store.
2. **Activities are called by name** (`"plan"`, `"run_step"`, `"compensate"`) and are bound methods of one `OrchestratorActivities` class, which holds the registry and store. The diagram shows `execute_activity(plan_activity, …)`. Calling by name keeps the workflow module free of LangChain imports in the sandbox.
3. **Saga is a stop-and-unwind loop, not `try/except ActivityError` (step 13).** Activity failures come back as failed step results. On the first failure the loop stops launching steps, lets running activities finish (their side effects are then known), and unwinds. The ordering is still `saga.compensation_stack()` (reverse round, then finish time), the same LIFO rule as LangGraph.
4. **Parallel gates are cancelled automatically on failure.** When a step fails, gates that are still waiting are cancelled and reported as `cancelled`. On LangGraph the operator has to resume the other interrupt with `cancel` before the saga can run.
5. **Retry exhaustion goes to the saga.** If a step's transient errors outlast `maximum_attempts=3`, the step is marked failed (`failure_type: RetriesExhausted`) and compensation runs. LangGraph leaves the thread in `error` for a manual resume. The same applies to compensations: an exhausted compensation ends in `compensation_failed`.
6. **Invalid approvals are rejected, not re-asked (step 9).** A malformed decision, a step that is not a waiting approval gate, or an approval sent before the gate is reached fails the update in the validator and leaves no history. The gate keeps waiting. `step_id` is optional when exactly one approval gate is waiting.
7. **Timer actions can arrive early.** `override_timer` / `cancel_timer` signals sent before the timer gate is reached are kept and applied when it is reached. Signals for unknown or already-finished gates are logged and ignored (signals have no validator).
8. **Planning uses `workflow.now()`.** The plan activity receives the workflow's clock, so `wake_at` is deterministic and follows the time-skipping test clock.
9. **`round` counts launch waves.** A step's round is the wave it was launched in; compensations get later rounds. LangGraph counts super-steps. Only the compensation ordering and the report use it.
10. **No OpenTelemetry interceptor (step 15).** LangSmith tracing inside the activities is unchanged; Temporal's own view is the Web UI.
11. **The report builder moved** from `graph.py finalize` to `src/durable_orchestrator/report.py` so both runtimes share it. LangGraph behaviour is unchanged.
12. **Queries.** `status` (summary), `state` (full state and event log) and `report`. `run()` returns the report dict rather than a `Result` type.
