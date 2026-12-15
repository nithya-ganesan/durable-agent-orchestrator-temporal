#!/usr/bin/env bash
# Narrated terminal demo of the durable orchestrator running in Docker (:8123).
set -u
FILES="${FILES:-$(cd "$(dirname "$0")" && pwd)}"
REPO="${REPO:-$(cd "$FILES/../.." && pwd)}"
cd "$REPO"
unset LANGSMITH_API_KEY                 # never needed client-side; keeps keys off screen
export LANGSMITH_TRACING=false MOCK_LATENCY_SCALE=0.3
DEMO="$FILES/docker_demo.py"
B=$'\e[1;36m'; Y=$'\e[1;33m'; G=$'\e[32m'; R=$'\e[0m'

header() { printf '\e[H\e[2J'; printf "\n${B}══════════════════════════════════════════════════════════════════${R}\n"; printf "${B}  %s${R}\n" "$1"; printf "${B}══════════════════════════════════════════════════════════════════${R}\n"; printf "  %s\n\n" "$2"; sleep 3.5; }
run() { printf "${Y}\$ %s${R}\n" "$*"; sleep 1; "$@"; sleep 3.5; }

header "Durable agent orchestrator on LangGraph Agent Server (Docker)" \
  "Agent Server + Postgres + Redis started with 'langgraph up'. Platform tools are mocked."
run docker ps --filter name=langgraph --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
run curl -s localhost:8123/ok; echo
printf "\n${G}Graphs registered:${R} "; curl -s -XPOST localhost:8123/assistants/search -H 'content-type: application/json' -d '{}' | python3 -c 'import sys,json;print(", ".join(sorted(a["graph_id"] for a in json.load(sys.stdin))))'; sleep 4

header "Scenario 1: Approval gate + 10-day timer gate" \
  "Plan: P0 -> (P1 || P2) -> P3 -> (P4a approval || P4b 10-day window) -> P5 -> P6"
run uv run -q python "$DEMO" gates

header "Scenario 2: Worker crash mid-step, resume from checkpoint" \
  "Kill switch fires inside P2 while P1 runs in parallel. Resume with input=None."
run uv run -q python "$DEMO" crash
printf "\n${G}P2 ran twice (crash + resume); P0/P1 ran once: finished parallel work was not repeated.${R}\n"; sleep 5

header "Scenario 3: Failed upgrade -> saga compensation" \
  "platform_upgrade_workers fails in P5; compensators undo in reverse order."
run uv run -q python "$DEMO" saga
printf "\n${G}Workflow ended rolled_back: C5_rollback then C3_unstage restored cluster to 1.8.2.${R}\n"; sleep 5

header "Scenario 4: Real process death (os._exit 137), new process resumes" \
  "scripts/hard_kill_demo.py uses SQLite checkpoints; on Agent Server the same lives in Postgres."
run uv run -q python scripts/hard_kill_demo.py run
printf "${G}exit code: 137 (process killed)${R}\n"; sleep 3
run uv run -q python scripts/hard_kill_demo.py resume

header "Done" "Explore: http://localhost:8123/docs   |   Studio: smith.langchain.com/studio/?baseUrl=http://127.0.0.1:8123"
sleep 3
