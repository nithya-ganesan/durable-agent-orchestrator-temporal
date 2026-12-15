# Durable agent orchestrator: demo talk track

Recordings:
- **Terminal demo, about 95 s:** `durable-orchestrator-demo.mp4` (also `durable-orchestrator-demo.gif`; replay `demo.cast` with `asciinema play demo.cast`)
- **API and thread state clip, about 33 s:** `agent-server-docs-clip.mp4`

To run it live instead: `TERM=xterm-256color ./docs/exploration/demo.sh` from the repo root, with the stack up on :8123

**Setup (title card).** This is a LangGraph workflow running on Agent Server, started locally with `langgraph up`, with Postgres for checkpoints and Redis for the task queue. It plans an AI-platform cluster upgrade from an agent registry. Every platform tool is mocked, so nothing touches real infrastructure, and no LLM key is needed because the sub-agents are scripted. You can see three containers running, the health check passing and three graphs registered: `orchestrator`, `waker` and `planner`.

**Scenario 1: approval gate and 10-day timer gate.** The planner turns the goal into layers: discovery, then precheck and backup check in parallel, staging, and then two gates in parallel. One gate is a human change approval (P4a). The other is a maintenance window 10 days out (P4b). The thread pauses on both. We approve P4a on the same thread, and only the timer stays waiting, so the two gates resume independently. Then we run the `waker` graph with a demo clock moved 10 days ahead. It finds the due timer, resumes only that interrupt ID, and the workflow runs the upgrade and the health check to **succeeded**. In production, an Agent Server cron runs the waker every few minutes.

**Scenario 2: worker crash mid-step, resume from checkpoint.** We inject a crash inside P2 (backup verify) while P1 runs in parallel. The run errors, but P1's result is already checkpointed. We resume the same thread with no new input and it continues from the last checkpoint. The execution counters prove it: P2 ran twice (crash, then retry) while P0 and P1 ran once each, so finished parallel work isn't repeated. The snapshot tool is idempotent, so the retry doesn't create a second backup.

**Scenario 3: failed upgrade and saga compensation.** We approve the change and override the window to open early. Then the worker-upgrade tool fails partway through P5, which leaves the cluster partly upgraded. The orchestrator switches to saga mode and runs compensators in reverse order. C5 rolls back to the pre-upgrade snapshot, and C3 unstages the 1.9.0 bundle. The workflow ends **rolled_back** with the cluster back on 1.8.2 and healthy. Saga is a design pattern built on durable steps, not a framework feature.

**Scenario 4: real process death.** `scripts/hard_kill_demo.py` calls `os._exit(137)` inside P2. That's a real process kill, not an exception. It uses SQLite checkpoints on the laptop, which plays the same role Postgres plays in Agent Server. A brand-new process resumes the thread and gets the same result as scenario 2: P2 ran twice and everything else once. The thread is then waiting on the two gates again.

**API and thread state clip.** The Agent Server ships its own API reference at `/docs` (Scalar), listing the assistants, threads, runs, crons and store endpoints. The clip then opens the stored state of two threads from the recording, pretty-printed as status plus `values.report`. The scenario 1 thread is succeeded with every step done. The scenario 3 thread is rolled_back: P5 failed, P6 didn't run, and the compensation log shows C5_rollback (restored snapshot 1.8.2, health green) followed by C3_unstage. For a visual graph view, use LangGraph Studio at https://smith.langchain.com/studio/?baseUrl=http://127.0.0.1:8123 (requires a LangSmith login).

## LangGraph Studio walkthrough (recorded: `studio-walkthrough.mp4`)

Recorded in Chrome, signed in to LangSmith, at https://smith.langchain.com/studio/?baseUrl=http://127.0.0.1:8123. The video has 16 captioned frames over about 1:45. Safari and the app's WebKit canvas can't reach `http://localhost` from an https page, so use Chrome for a live demo.

**Graphs (frames 1–3).** Open the assistant dropdown and show `orchestrator` (plan → dispatch → run_step loop → finalize), `waker` (a single sweep node that wakes due timer gates) and `planner` (preview of the plan for a goal). The structure is small; durability comes from the checkpointer, not from extra nodes.

**Start a run (frames 4–5).** Submit `{"goal": "Upgrade the AI platform cluster to 1.9.0", "params": {"cluster_id": "aip-studio-chrome", "target_version": "1.9.0", "maintenance_window_delay": "10d"}}`. Studio streams each super-step: plan, then dispatch fanning out run_step for independent steps in parallel.

**Two gates at once (frames 6–7).** The run pauses with two parallel interrupts. Interrupt 1/2 is the timer gate `P4b_maintenance_window` with a `wake_at` 10 days out. Interrupt 2/2 is the approval gate `P4a_change_approval` for the change-advisory-board, carrying its evidence: backup.verified, bundle.staged, cluster.inventory and precheck.report. Both are stored in Postgres, so the thread can sit here for days and survive restarts.

**Approve from Studio (frames 8–9).** Answer the approval interrupt with `{"approved": true, "approver": "cab-lead", "comment": "Approved from LangGraph Studio"}` and click Resume. The approval clears, and the thread parks again on the remaining timer gate.

**Timer gate (frames 10–12).** An operator overrides the maintenance window with `{"action": "override", "by": "operator"}`. Normally the `waker` cron does this when `wake_at` passes. The remaining steps run, and finalize writes `status: succeeded` and a report (target `upgrade.verified`, no compensations).

**Time travel (frames 13–14).** Every node boundary is a checkpoint. Click one to get **View state**, which here shows the thread still `running` mid-flight, and **Re-run from here**, which forks a new branch from that checkpoint, optionally with edited state.

**Saga rollback (frames 15–16).** Open the rolled_back thread from the terminal demo (`01a275a8-66ca-…`). Finalize ends `rolled_back`, and `report.compensations` lists the undo steps in reverse order: `C5_rollback` undoes `P5_upgrade`, then `C3_unstage` undoes `P3_prepare_stage`. Both succeeded.
