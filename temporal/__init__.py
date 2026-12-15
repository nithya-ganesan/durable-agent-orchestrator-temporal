"""Temporal runtime for the durable orchestrator.

Runs the same registry, planner, sub-agents, idempotent tools, saga ordering and report as the
LangGraph runtime in src/durable_orchestrator, but on Temporal:

    temporal/workflows/orchestrator.py   OrchestratorWorkflow: dispatch loop, gates, saga, Continue-As-New
    temporal/activities/plan.py          plan activity (registry + planner.build_plan)
    temporal/activities/run_step.py      run_step / compensate activities (sub-agent + idempotent tools)
    temporal/worker.py                   worker process
    temporal/starter.py                  CLI: start, approve/reject, override/cancel timer, status, result
    temporal/e2e.py                      end-to-end scenarios against a running Temporal server
"""
