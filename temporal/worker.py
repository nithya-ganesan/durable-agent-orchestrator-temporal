"""Run a Temporal worker for the orchestrator.

    uv run python -m temporal.worker            # connects to $TEMPORAL_ADDRESS (localhost:7233)

The activities write to a SQLite LangGraph store ($TEMPORAL_STORE_PATH, default
.temporal-demo/store.sqlite) holding the idempotency ledger, the mock platform and the fault
markers, so any worker process that shares the file continues where a killed one stopped.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
from concurrent.futures import ThreadPoolExecutor

from langgraph.store.base import BaseStore
from temporalio.client import Client
from temporalio.worker import Worker

from durable_orchestrator.registry import load_registry

from .activities import OrchestratorActivities
from .shared import TASK_QUEUE, TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE
from .store import open_store
from .workflows.orchestrator import OrchestratorWorkflow

DEFAULT_STORE_PATH = ".temporal-demo/store.sqlite"


def build_worker(
    client: Client,
    store: BaseStore,
    *,
    task_queue: str = TASK_QUEUE,
    max_workers: int = 16,
    heartbeat_every: float = 2.0,
    **worker_options,
) -> Worker:
    acts = OrchestratorActivities(load_registry(), store, heartbeat_every=heartbeat_every)
    return Worker(
        client,
        task_queue=task_queue,
        workflows=[OrchestratorWorkflow],
        activities=[acts.plan, acts.run_step, acts.compensate],
        activity_executor=ThreadPoolExecutor(max_workers=max_workers),
        max_concurrent_activities=max_workers,
        **worker_options,
    )


async def main() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    store_path = os.environ.get("TEMPORAL_STORE_PATH", DEFAULT_STORE_PATH)
    store = open_store(store_path)
    client = await Client.connect(TEMPORAL_ADDRESS, namespace=TEMPORAL_NAMESPACE)
    worker = build_worker(client, store)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    print(f"worker: address={TEMPORAL_ADDRESS} namespace={TEMPORAL_NAMESPACE} task_queue={TASK_QUEUE} store={store_path}", flush=True)
    async with worker:
        await stop.wait()


if __name__ == "__main__":
    asyncio.run(main())
