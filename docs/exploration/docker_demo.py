"""Drive the orchestrator running in Docker (langgraph up, :8123) through the README scenarios.

    uv run python <this file> gates|crash|saga
"""
import json, os, sys
from langgraph_sdk import get_sync_client

URL = os.environ.get("LANGGRAPH_URL", "http://localhost:8123")
c = get_sync_client(url=URL)
UPGRADE = {"goal": "Upgrade the AI platform cluster to 1.9.0",
           "params": {"cluster_id": "aip-demo", "target_version": "1.9.0", "maintenance_window_delay": "10d"}}


def show(tid, label):
    t = c.threads.get(tid)
    st = c.threads.get_state(tid)
    v = st["values"] or {}
    ints = [{"id": i["id"][:8], "type": i["value"].get("type"), "step": i["value"].get("step_id"),
             **({"wake_at": i["value"]["wake_at"]} if "wake_at" in i["value"] else {})} for i in st.get("interrupts", [])]
    print(f"\n== {label}: thread_status={t['status']} wf_status={v.get('status')}")
    print("   completed:", sorted(v.get("results") or {}))
    if ints: print("   waiting on:", json.dumps(ints))
    if v.get("compensations"):
        print("   compensations:", [x["agent"] for x in sorted(v["compensations"].values(), key=lambda x: x["round"])])
    return st


def start(inp, cluster):
    inp = json.loads(json.dumps(inp)); inp["params"]["cluster_id"] = cluster
    tid = c.threads.create()["thread_id"]
    print(f"thread {tid}  ({URL}/threads/{tid})")
    return tid, inp


def gates():
    tid, inp = start(UPGRADE, "aip-gates")
    c.runs.wait(tid, "orchestrator", input=inp, durability="sync")
    st = show(tid, "after first run (paused at P4a approval || P4b timer)")
    appr = next(i for i in st["interrupts"] if i["value"]["type"] == "approval")
    print(f"\n-> human approves P4a (interrupt {appr['id'][:8]}) on the same thread")
    c.runs.wait(tid, "orchestrator", command={"resume": {appr["id"]: {"approved": True, "approver": "cab", "comment": "ok"}}}, durability="sync")
    show(tid, "after approval (timer still waiting)")
    print("\n-> run waker graph with demo clock +10d")
    w = c.runs.wait(None, "waker", input={"advance": "10d", "thread_ids": [tid]})
    print("   waker:", json.dumps(w)[:400])
    c.runs.join(tid, c.runs.list(tid, limit=1)[0]["run_id"])
    show(tid, "after timed wake")


def crash():
    inp = {**UPGRADE, "faults": {"kill": {"step": "P2_backup_verify", "before_tool": "platform_record_known_good", "mode": "raise"}}}
    tid, inp = start(inp, "aip-crash")
    r = c.runs.wait(tid, "orchestrator", input=inp, durability="sync", raise_error=False)
    print("   run result:", json.dumps(r)[:300])
    show(tid, "after crash in P2 (P1 ran in parallel)")
    print("\n-> resume same thread with input=None")
    c.runs.wait(tid, "orchestrator", input=None, durability="sync")
    show(tid, "after resume")
    ex = c.store.search_items(["demo_executions", tid], limit=50)["items"]
    print("   executions:", {i["key"]: i["value"]["count"] for i in ex})


def saga():
    inp = {**UPGRADE, "faults": {"fail": {"tool": "platform_upgrade_workers"}}}
    tid, inp = start(inp, "aip-saga")
    c.runs.wait(tid, "orchestrator", input=inp, durability="sync")
    st = show(tid, "paused at gates")
    resume = {}
    for i in st["interrupts"]:
        resume[i["id"]] = {"approved": True, "approver": "cab"} if i["value"]["type"] == "approval" else {"action": "override", "by": "cab"}
    print("\n-> approve + override window; P5 will fail mid-upgrade")
    c.runs.wait(tid, "orchestrator", command={"resume": resume}, durability="sync")
    show(tid, "after failure")


if __name__ == "__main__":
    {"gates": gates, "crash": crash, "saga": saga}[sys.argv[1]]()
