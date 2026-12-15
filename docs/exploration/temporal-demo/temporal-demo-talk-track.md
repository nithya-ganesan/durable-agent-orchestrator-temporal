# Durable agent orchestrator on Temporal: demo talk track

Recordings:
- **Terminal demo, about 2:18:** `temporal-demo.mp4` (also `temporal-demo.gif`; replay `temporal-demo.cast` with `asciinema play temporal-demo.cast`)
- **Temporal Web UI walkthrough, about 2:04:** `temporal-ui-walkthrough.mp4` (19 captioned frames, 1536x720)

To run it live instead:

```bash
docker compose -f temporal/docker-compose.yml up -d      # Temporal dev server: gRPC :7233, Web UI :8233
uv sync --all-extras                                     # in <repo>, creates .venv with temporalio
TERM=xterm-256color REPO=<repo> FILES=<this folder> ./demo.sh
```

`FILES` must be an absolute path, because the script `cd`s into `<repo>`. The script starts its own worker on task queue `temporal-demo`, so it doesn't clash with a worker on the default queue. Re-running it needs fresh workflow IDs: set `TAG=demo2`, or reset the server with `docker compose -f temporal/docker-compose.yml down -v`.

## Terminal demo (recorded: `temporal-demo.mp4`)

**Setup (title card).** The same orchestrator now runs on Temporal instead of LangGraph Agent Server. A Temporal dev server runs in Docker (`docker compose ps` shows it healthy on :7233, with the UI on :8233). A Python worker hosts `OrchestratorWorkflow` and runs the same registry, planner, sub-agents and mocked platform tools as activities. Nothing touches real infrastructure, and no LLM key is needed. Postgres checkpoints, the Redis queue and the waker cron are all absent: Temporal's event history covers all three.

**Scenario 1: approval gate (Update) and timer gate (durable timer).** The planner produces P0 → (P1 ∥ P2) → P3 → (P4a approval ∥ P4b window 45 s out) → P5 → P6. The run parks on both gates. First we aim an approval at the wrong step (P3). The Update validator rejects it synchronously, and nothing lands in history. Then the change-advisory-board approves P4a through `approve`, a workflow Update, so the caller gets a result back. Only the timer is left. Nobody touches it: when the window opens, Temporal fires the durable timer itself, and the run finishes succeeded. No waker graph and no cron are involved.

**Scenario 2: worker process dies mid-activity, a new worker resumes.** The kill fault calls `os._exit(137)` inside P2 (backup verify) while P1 runs in parallel. The terminal shows the worker exiting with 137. That's a real process death, not an exception. `pending` shows P2 as attempt 1, STARTED, with no worker alive. After the 10 s heartbeat timeout, the server marks it failed ("Heartbeat timeout") and schedules attempt 2. We start a brand-new worker, and it picks up the retry. The run continues to the gates. The execution counters show P2 ran twice and P0, P1 and P3 ran once each, so finished parallel work wasn't repeated. A replay of the full 35-event history against the workflow code is deterministic. That's how Temporal rebuilds state instead of loading a checkpoint.

**Scenario 3: failed upgrade and saga compensation.** We approve P4a (Update) and open the 10-day window early with the `override_timer` Signal. Then `platform_upgrade_workers` fails in P5 with a non-retryable `StepFailure`, which leaves the cluster partly upgraded. The workflow's `except` branch runs compensation activities in reverse order: C5_rollback undoes P5_upgrade, then C3_unstage undoes P3_prepare_stage. The workflow ends **rolled_back**, and the cluster is back on 1.8.2.

**Scenario 4: Continue-As-New.** With `--max-rounds-per-run 2`, the workflow continues as new every two dispatch waves. It carries its state forward under the same workflow ID. The listing shows three runs for `demo-can`: CONTINUED_AS_NEW (29 events), CONTINUED_AS_NEW (22) and COMPLETED (17). Each history stays small, however long the orchestration lives. This is new compared with the LangGraph runtime, where the thread's checkpoint history just grows.

**Done card.** The Web UI is at http://localhost:8233. Unit tests run with `uv run pytest tests/test_temporal.py` (time-skipping `WorkflowEnvironment`). The end-to-end check against the dockerised server is `python -m temporal.e2e`.

## Temporal Web UI walkthrough (recorded: `temporal-ui-walkthrough.mp4`)

Recorded with headless Chromium against http://localhost:8233 (Temporal UI 2.56.4, server 1.32.2), with the browser chrome cropped out. Worker identities and sticky task-queue names include the machine hostname, so they were masked as `worker@demo-host` before each capture. The video has 19 captioned frames over about 2:04, after a title card.

**Workflow list (frame 1).** Every orchestration is one `OrchestratorWorkflow` execution. The list shows the terminal-demo runs, a rolled-back saga and the Continue-As-New chain.

**Two gates at once (frames 2–3).** Start a new run, `ui-walkthrough`, with `maintenance_window_delay=10d`. The timeline shows the planner and the P0–P3 activities finishing, then the run parks on two parallel gates. The long yellow bar is the P4b maintenance-window durable timer. Pending Activities is empty: while it waits, the run holds no worker slot and no thread. It's just a timer and a `wait_condition` recorded in history.

**Queries (frames 4–5).** On the Queries tab, the `status` query returns the completed steps plus `waiting`: the P4a approval gate and the P4b timer gate. The `state` query returns the full orchestration state: plan, step results, idempotency keys and the event log. Queries are read-only and never add events to history.

**Approve from the UI (frames 6–7).** Use More Actions → Send an Update with name `approve` and data `{"approved": true, "approver": "cab", "comment": "CR-1042 approved in the Temporal UI"}`. The update validator would reject an unknown or already-decided gate before anything reaches history. This one is accepted and completed, and both events show in Event History.

**Override the timer and finish (frames 8–9).** Use More Actions → Send a Signal with name `override_timer` and data `{"by": "oncall"}`. The timer is cancelled and the remaining steps run. The run is COMPLETED, and its timeline shows the approve Update and override_timer Signal markers, then P5 upgrade and P6 health verification.

**Event history (frames 10–11).** The All view lists every workflow task, activity scheduled/started/completed and timer as an event. This history replaces the checkpoints and the resume logic. The Compact view groups it into Signal received, Workflow Update, Timer, and one row per activity with its attempt number. Replaying this history rebuilds the workflow state.

**Saga rollback (frames 12–13).** Open `demo-saga` from the terminal demo. On the timeline, P5 upgrade fails with a non-retryable `StepFailure` (red), and the compensation activities run after it in reverse: compensate P5_upgrade, then compensate P3_prepare_stage. The result reports `rolled_back`.

**Crash and resume (frames 14–17).** Start `ui-crash` on its own task queue with the process-kill fault in P2_backup_verify. Frame 14 is taken after the worker dies (exit 137). The server detected the death by heartbeat timeout, and attempt 2/3 is already STARTED. That's because a second worker was polling the same queue, which is how a fleet behaves. That worker hit the same kill fault. In frame 15, attempt 3/3 is SCHEDULED with the heartbeat-timeout failure attached, waiting for any live worker. A fresh worker starts. In frame 16, P2_backup_verify completes on attempt 3, P3 runs and the run parks on the gates again. In frame 17, the full history shows the completed activity with `activity_attempt` 3, while P0 and P1 stay on attempt 1. That's replay, not re-execution.

**Continue-As-New (frames 18–19).** Filter the list on `WorkflowId = 'demo-can'`: one logical orchestration is a chain of three runs, two CONTINUED AS NEW and one COMPLETED. The first run's history ends in *Workflow Execution Continued As New*, which carries state into the next run so no single history grows without bound.

## How the frames were made

`ui-frames/shots/` holds the raw 1536x579 screenshots, and `ui-frames/list.txt` holds one `path|caption` line per frame. To rebuild the video, run this from this folder:

```bash
python ui-frames/render.py
ffmpeg -f concat -i ui-frames/out/concat.txt -vf "fps=25,format=yuv420p" -c:v libx264 -crf 20 temporal-ui-walkthrough.mp4
```

`render.py` needs Pillow and the macOS Arial fonts.
