#!/usr/bin/env bash
# Narrated terminal demo of the durable orchestrator on Temporal (dev server in Docker, :7233 / UI :8233).
#   TERM=xterm-256color REPO=<repo checkout> FILES=<this folder> ./demo.sh
set -u
cd "$REPO"
unset LANGSMITH_API_KEY                 # never needed here; keeps keys off screen
export LANGSMITH_TRACING=false MOCK_LATENCY_SCALE=0.3
export TEMPORAL_TASK_QUEUE=temporal-demo TEMPORAL_HEARTBEAT_TIMEOUT=10
export TEMPORAL_STORE_PATH="$(mktemp -d)/store.sqlite"
TAG=${TAG:-demo}
PY="$REPO/.venv/bin/python"; DEMO="$FILES/temporal_demo.py"
B=$'\e[1;36m'; Y=$'\e[1;33m'; G=$'\e[32m'; RD=$'\e[31m'; R=$'\e[0m'

header() { printf '\e[H\e[2J'; printf "\n${B}══════════════════════════════════════════════════════════════════${R}\n"; printf "${B}  %s${R}\n" "$1"; printf "${B}══════════════════════════════════════════════════════════════════${R}\n"; printf "  %s\n\n" "$2"; sleep 3.5; }
say()    { printf "\n${G}%s${R}\n" "$*"; sleep 3; }
show()   { "$PY" "$DEMO" "$@"; sleep 3; }
quiet()  { "$PY" "$DEMO" "$@" >/dev/null; }
cmdline(){ local out="" a; for a in "$@"; do case "$a" in *[\ \{\"]*) out+=" '$a'";; *) out+=" $a";; esac; done; printf "${Y}\$ python -m temporal.starter%s${R}\n" "$out"; }
starter(){ cmdline "$@"; sleep 1; "$PY" -m temporal.starter "$@"; local rc=$?; sleep 2.5; return $rc; }
worker() { printf "${Y}\$ python -m temporal.worker &${R}\n"; "$PY" -u -m temporal.worker >>"$TEMPORAL_STORE_PATH.worker.log" 2>&1 & WORKER=$!; sleep 2; printf "  worker pid %s polling task queue '%s'\n" "$WORKER" "$TEMPORAL_TASK_QUEUE"; sleep 2; }
UPGRADE=(-p cluster_id=aip-demo -p target_version=1.9.0)

header "Durable agent orchestrator on Temporal (Docker)" \
  "Temporal dev server via docker compose; a Python worker runs the same planner, sub-agents and tools. Platform is mocked."
printf "${Y}\$ docker compose -f temporal/docker-compose.yml ps${R}\n"; sleep 1
docker compose -f temporal/docker-compose.yml ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}"; sleep 3
printf "${Y}\$ temporal operator cluster health${R}\n"; sleep 1
docker compose -f temporal/docker-compose.yml exec -T temporal temporal operator cluster health; sleep 3
worker

header "Scenario 1: Approval gate (Update) + timer gate (durable timer)" \
  "Plan: P0 -> (P1 || P2) -> P3 -> (P4a approval || P4b window in 45 s) -> P5 -> P6. No waker, no cron."
starter start "Upgrade the AI platform cluster to 1.9.0" --id "$TAG-gates" "${UPGRADE[@]}" -p maintenance_window_delay=45s
quiet wait "$TAG-gates" gates 60
show show "$TAG-gates" "paused at P4a approval || P4b timer"
say "-> an approval aimed at the wrong step is rejected by the Update validator (nothing lands in history)"
starter approve "$TAG-gates" --step P3_prepare_stage --approver cab
say "-> the change-advisory-board approves P4a"
starter approve "$TAG-gates" --approver cab --comment "CR-1042 approved"
show show "$TAG-gates" "after approval (timer still waiting)"
say "-> nobody touches the timer: Temporal fires it when the window opens"
quiet wait "$TAG-gates" closed 60
show show "$TAG-gates" "after the timer fired"

header "Scenario 2: Worker process dies mid-activity (os._exit 137), a new worker resumes" \
  "Kill switch fires inside P2 while P1 runs in parallel. The Temporal server notices via the 10 s heartbeat timeout."
KILL=(start "Upgrade the AI platform cluster to 1.9.0" --id "$TAG-crash" "${UPGRADE[@]}" -p maintenance_window_delay=10d
  --faults '{"kill": {"step": "P2_backup_verify", "before_tool": "platform_record_known_good", "mode": "process"}}')
cmdline "${KILL[@]}"; sleep 1; "$PY" -m temporal.starter "${KILL[@]}"
wait "$WORKER"; printf "${RD}worker pid %s exited with code %s (process killed)${R}\n" "$WORKER" "$?"
show pending "$TAG-crash" "right after the crash"
say "-> no worker is alive. The server waits for the 10 s heartbeat timeout, then schedules attempt 2"
sleep 7
show pending "$TAG-crash" "after the heartbeat timeout"
worker
quiet wait "$TAG-crash" gates 60
show show "$TAG-crash" "new worker took over"
"$PY" "$DEMO" execs "$TAG-crash"; sleep 2
"$PY" "$DEMO" replay "$TAG-crash"
say "P2 ran twice (crash + retry); P0/P1/P3 ran once: finished parallel work was not repeated."
starter approve "$TAG-crash" --approver cab >/dev/null
starter override-timer "$TAG-crash" --by oncall >/dev/null
quiet wait "$TAG-crash" closed 60

header "Scenario 3: Failed upgrade -> saga compensation" \
  "platform_upgrade_workers fails in P5 (non-retryable StepFailure); compensation activities undo in reverse order."
starter start "Upgrade the AI platform cluster to 1.9.0" --id "$TAG-saga" "${UPGRADE[@]}" -p maintenance_window_delay=10d \
  --faults '{"fail": {"tool": "platform_upgrade_workers"}}'
quiet wait "$TAG-saga" gates 60
say "-> approve P4a (Update) and open the 10-day window early (override_timer Signal)"
starter approve "$TAG-saga" --approver cab
starter override-timer "$TAG-saga" --by oncall
quiet wait "$TAG-saga" closed 60
show show "$TAG-saga" "after the failure"
say "Workflow ended rolled_back: C5_rollback then C3_unstage restored the cluster to 1.8.2."

header "Scenario 4: Continue-As-New keeps the event history short" \
  "--max-rounds-per-run 2 forces a new run every 2 dispatch waves; state is carried over, the workflow ID stays the same."
starter start "Upgrade the AI platform cluster to 1.9.0" --id "$TAG-can" "${UPGRADE[@]}" -p maintenance_window_delay=10d --max-rounds-per-run 2
quiet wait "$TAG-can" gates 60
starter approve "$TAG-can" --approver cab >/dev/null
starter override-timer "$TAG-can" --by oncall >/dev/null
quiet wait "$TAG-can" closed 60
show show "$TAG-can" "final run"
printf "${Y}\$ temporal workflow list -q \"WorkflowId = '%s'\"${R}\n" "$TAG-can"; sleep 1
"$PY" "$DEMO" runs "$TAG-can"; sleep 4

kill "$WORKER" 2>/dev/null
header "Done" "Temporal Web UI: http://localhost:8233   |   tests: uv run pytest tests/test_temporal.py   |   e2e: python -m temporal.e2e"
sleep 3
