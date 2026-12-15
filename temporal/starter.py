"""CLI for the Temporal runtime: start a workflow, drive its gates, inspect it.

    uv run python -m temporal.starter start "upgrade cluster c-123 to 1.9.0" \
        -p cluster_id=c-123 -p target_version=1.9.0 -p maintenance_window_delay=30s
    uv run python -m temporal.starter status  <workflow-id>
    uv run python -m temporal.starter approve <workflow-id> --approver alice [--step P4a_change_approval]
    uv run python -m temporal.starter reject  <workflow-id> --approver alice --comment "not today"
    uv run python -m temporal.starter override-timer <workflow-id> --by oncall
    uv run python -m temporal.starter cancel-timer   <workflow-id> --by oncall
    uv run python -m temporal.starter result  <workflow-id>
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import uuid
from typing import Any

from temporalio.client import Client, WorkflowUpdateFailedError

from .shared import TASK_QUEUE, TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE, WORKFLOW_NAME, OrchestratorInput


def _kv(items: list[str]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for item in items or []:
        if "=" not in item:
            raise SystemExit(f"-p expects key=value, got {item!r}")
        k, v = item.split("=", 1)
        try:
            out[k] = json.loads(v)
        except json.JSONDecodeError:
            out[k] = v
    return out


def _print(obj: Any) -> None:
    print(json.dumps(obj, indent=2, default=str))


async def _run(args: argparse.Namespace) -> int:
    client = await Client.connect(args.address, namespace=args.namespace)
    if args.cmd == "start":
        inp = OrchestratorInput(
            goal=args.goal,
            target=args.target,
            params=_kv(args.param),
            faults=json.loads(args.faults) if args.faults else {},
            max_rounds_per_run=args.max_rounds_per_run,
        )
        wf_id = args.id or f"upgrade-{uuid.uuid4().hex[:8]}"
        handle = await client.start_workflow(WORKFLOW_NAME, inp, id=wf_id, task_queue=args.task_queue)
        print(f"started {wf_id} (run {handle.result_run_id})")
        print(f"web ui: http://localhost:8233/namespaces/{args.namespace}/workflows/{wf_id}")
        if args.wait:
            _print(await handle.result())
        return 0

    handle = client.get_workflow_handle(args.workflow_id)
    if args.cmd in ("approve", "reject"):
        decision = {"approved": args.cmd == "approve", "approver": args.approver, "comment": args.comment}
        if args.step:
            decision["step_id"] = args.step
        try:
            _print(await handle.execute_update("approve", decision))
        except WorkflowUpdateFailedError as e:
            print(f"rejected by validator: {e.cause}", file=sys.stderr)
            return 2
    elif args.cmd in ("override-timer", "cancel-timer"):
        payload = {"by": args.by}
        if args.step:
            payload["step_id"] = args.step
        await handle.signal(args.cmd.replace("-", "_"), payload)
        print(f"sent {args.cmd} to {args.workflow_id}")
    elif args.cmd == "status":
        _print(await handle.query("status"))
    elif args.cmd == "state":
        _print(await handle.query("state"))
    elif args.cmd == "result":
        _print(await handle.result())
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m temporal.starter", description=__doc__.split("\n")[0])
    p.add_argument("--address", default=TEMPORAL_ADDRESS)
    p.add_argument("--namespace", default=TEMPORAL_NAMESPACE)
    p.add_argument("--task-queue", default=TASK_QUEUE)
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("start", help="start an orchestration")
    s.add_argument("goal", nargs="?", default="")
    s.add_argument("--target", help="goal id from registry/agents.yaml (skips goal routing)")
    s.add_argument("-p", "--param", action="append", default=[], help="key=value (value parsed as JSON if possible)")
    s.add_argument("--faults", help='JSON, e.g. \'{"fail": {"tool": "platform_upgrade_workers"}}\'')
    s.add_argument("--id", help="workflow id (default upgrade-<random>)")
    s.add_argument("--max-rounds-per-run", type=int, help="Continue-As-New after this many dispatch waves")
    s.add_argument("--wait", action="store_true", help="wait for and print the report")

    for name in ("approve", "reject"):
        a = sub.add_parser(name, help=f"{name} a waiting approval gate (workflow update)")
        a.add_argument("workflow_id")
        a.add_argument("--step", help="gate step id (optional when exactly one approval gate is waiting)")
        a.add_argument("--approver", default="cli")
        a.add_argument("--comment", default="")
    for name in ("override-timer", "cancel-timer"):
        t = sub.add_parser(name, help=f"{name.split('-')[0]} a timer gate (signal)")
        t.add_argument("workflow_id")
        t.add_argument("--step", help="gate step id (optional when the plan has one timer gate)")
        t.add_argument("--by", default="cli")
    for name in ("status", "state", "result"):
        q = sub.add_parser(name, help={"status": "query status", "state": "query full state", "result": "wait for the report"}[name])
        q.add_argument("workflow_id")

    return asyncio.run(_run(p.parse_args(argv)))


if __name__ == "__main__":
    sys.exit(main())
