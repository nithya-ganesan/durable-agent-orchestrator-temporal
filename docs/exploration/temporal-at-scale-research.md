# Temporal at scale: limits, the "larger context" risk and mitigations

This was researched for evaluating a move of durable-agent-orchestrator from LangGraph to Temporal. Every claim cites a primary source: Temporal docs, `temporalio/temporal` source, or LangGraph docs. Items marked **unverified** could not be confirmed from a primary source.

## TL;DR

- **The "larger context" problem is real, but you can work around it.**
  - Temporal stores every Workflow and Activity input and result in Event History.
  - The hard limits are a 2 MB payload, a 4 MB gRPC message, 50 MB or 51,200 events of history, and 2,000 pending activities, child workflows or signals per workflow.
  - Temporal's own docs name "AI agent conversations" as a case where cumulative history size degrades performance ([External Storage](https://docs.temporal.io/external-storage)).
- **Some limit violations terminate the workflow.** This happens when a workflow task produces a gRPC message over 4 MB, or when history exceeds its error limits. On older SDKs, an oversized input also terminates the workflow.
- **Temporal documents the mitigations.** The options are claim-check through the built-in External Storage feature (Public Preview), Continue-As-New, payload compression, batching, and passing references instead of full context.
- **Other costs at scale:**
  - per-Action pricing on Temporal Cloud
  - a guideline of about 5 signals per second per workflow
  - code must be deterministic, which brings versioning work
  - a shard count that is fixed when you self-host
  - running Cassandra or SQL plus a visibility store yourself
- **Verdict for this orchestrator:** a design constraint you can manage, not a blocker, as long as large LLM context is passed by reference rather than through Temporal.

## 1. Limits

| Limit | Default | Config key | When the limit is hit | Source |
|---|---|---|---|---|
| Payload (blob) size | 2 MB is an error and 512 KB a warning. The value is fixed on Cloud. | `limit.blobSize.error` / `.warn` | Newer SDKs (Go 1.43+, Java 1.41+, Python 1.23+, TS 1.21+, .NET 1.18+) fail the workflow task with `PAYLOADS_TOO_LARGE`, and the workflow stays open. On older SDKs, an oversized input terminates the workflow and an oversized activity result fails the activity. | [blob-size troubleshooting](https://docs.temporal.io/troubleshooting/blob-size-limit-error), [constants.go](https://github.com/temporalio/temporal/blob/main/common/dynamicconfig/constants.go) |
| gRPC message | 4 MB per request. This covers all commands in one workflow task. | gRPC limit, not a Temporal key | Workflow task: the workflow is **terminated** (`GRPC_MESSAGE_TOO_LARGE`). Activity task: the activity retries until `ScheduleToCloseTimeout`, or forever if none is set. | [blob-size troubleshooting](https://docs.temporal.io/troubleshooting/blob-size-limit-error) |
| History transaction | 4 MB. Not configurable on Cloud. | `DefaultTransactionSizeLimit` | The maximum size of a single persisted transaction. Detailed behavior is **unverified**. | [self-hosted defaults](https://docs.temporal.io/self-hosted-guide/defaults), [Cloud limits](https://docs.temporal.io/evaluate/cloud/limits) |
| History size | 50 MB is an error, 10 MB a warning, and at 4 MB the server suggests Continue-As-New. | `limit.historySize.error` / `.warn` / `.suggestContinueAsNew` | The workflow is **terminated** at the error limit. | constants.go, [self-hosted defaults](https://docs.temporal.io/self-hosted-guide/defaults) |
| History event count | 51,200 is an error, 10,240 a warning, and at 4,096 the server suggests Continue-As-New. | `limit.historyCount.*` | The workflow is **terminated** at the error limit. | constants.go, [Cloud limits](https://docs.temporal.io/evaluate/cloud/limits) |
| Pending activities | 2,000. The docs recommend no more than 500. | `limit.numPendingActivities.error` | The command fails, and the workflow task is retried rather than the workflow being terminated. | constants.go, [workflow limits](https://docs.temporal.io/workflow-execution/limits) |
| Pending child workflows | 2,000 | `limit.numPendingChildExecutions.error` | Same as pending activities: the command fails and the task is retried. | constants.go |
| Pending external signals and cancel requests | 2,000 each | `limit.numPendingSignals.error`, `limit.numPendingCancelRequests.error` | The command fails. | constants.go |
| Pending timers | Not found. **Unverified.** | — | — | — |
| Signals per execution | 10,000. The docs recommend no more than about 5 per second per workflow. | `history.maximumSignalsPerExecution` | No further signals are processed. | constants.go, [Cloud limits](https://docs.temporal.io/evaluate/cloud/limits) |
| Updates per execution | 10 in flight and 2,000 in total | `history.maxInFlightUpdates`, `history.maxTotalUpdates` | Rejected. This is inferred from the key names and **unverified**. | constants.go |
| Memo size | 2 MB is an error and 2 KB a warning. | `limit.memoSize.*` | The operation fails. Inferred. | constants.go |
| Search attributes | 2 KB per value, 40 KB in total, 100 keys. Cloud also caps custom attributes per type. | `frontend.searchAttributes*Limit` | Rejected. | constants.go, [Cloud limits](https://docs.temporal.io/evaluate/cloud/limits) |
| Mutable state size | 8 MB is an error and 1 MB a warning. | `limit.mutableStateSize.*` | The effect is undocumented and **unverified**. | constants.go |
| Cloud Visibility API | 30 calls per second per namespace. Fixed. | — | Throttled. | [Cloud limits](https://docs.temporal.io/evaluate/cloud/limits) |
| Cloud actions per second (APS) | 500 per namespace by default, with On-Demand or Provisioned capacity | — | `ResourceExhausted`. The SDKs retry, and calls fail once retries run out. | [Cloud limits](https://docs.temporal.io/evaluate/cloud/limits) |
| Cloud Workflow Id reuse | 1 new execution per second per Workflow Id, including Continue-As-New | — | `ResourceExhausted` | [Cloud limits](https://docs.temporal.io/evaluate/cloud/limits) |

## 2. Is "larger context" a real problem for LLM agents?

- **History accumulates.** "Every Activity input and output is persisted… Large histories degrade Workflow Task latency." The docs explicitly list AI agent conversations as a case ([External Storage](https://docs.temporal.io/external-storage)).
  - Temporal's own [agentic-loop recipe](https://docs.temporal.io/ai/cookbook/agentic-loop-tool-call-openai-python) passes the accumulated conversation into each LLM activity.
  - For N turns, that stores roughly O(N²) bytes, so it quickly reaches the 2 MB payload limit or the 10–50 MB history limits.
- **Replay costs time.** A worker keeps workflow state in its sticky cache. A cache miss, an eviction or a worker restart replays the whole history ([sticky execution](https://docs.temporal.io/sticky-execution)). Replay is not billed as Actions ([actions](https://docs.temporal.io/evaluate/cloud/actions)).
- **Each cached workflow uses memory.** In Java, every cached workflow holds a thread plus its state, controlled by `workflowCacheSize` and `maxWorkflowThreadCount` ([worker performance](https://docs.temporal.io/develop/worker-performance/configuration)). No primary source gives replay latency or memory per MB of history, so those figures are **unverified**.
- **Temporal Cloud discourages sustained large payloads.** The 2 MB limit "is not a sustained-throughput target". Sustained large payloads "can degrade Namespace performance", and Temporal may rate-limit them ([Cloud limits](https://docs.temporal.io/evaluate/cloud/limits)).

## 3. Documented mitigations

- **Claim check / External Storage (Public Preview).** The SDK uploads any payload above a threshold to S3 or a similar store and keeps only a reference in history ([External Storage](https://docs.temporal.io/external-storage)). Python SDK 1.25+ ships an `S3StorageDriver` ([claim-check recipe](https://docs.temporal.io/ai/cookbook/claim-check-pattern-python)). A custom `PayloadCodec` is the alternative.
- **Continue-As-New.** Start a new run with compact state when "Continue-As-New Suggested" is set, which the server does at 4 MB or 4,096 events. This also reduces versioning drift ([Continue-As-New](https://docs.temporal.io/workflow-execution/continue-as-new)).
- **Compression.** Use a payload codec, or let Temporal Proxy compress payloads without worker changes. This only delays the problem if payloads keep growing ([blob-size troubleshooting](https://docs.temporal.io/troubleshooting/blob-size-limit-error)).
- **Batching.** Keep each workflow task under 4 MB and fewer than 500 concurrent operations (same source).
- **Child workflows.** Each child workflow has its own history. Using them to split history across children is an *inference* from the limits; no page explicitly recommends it.
- **Keep LLM context external.** Temporal's [long-term memory with AgentCore](https://docs.temporal.io/ai/featured/long-term-memory-agentcore.md) example keeps agent memory outside history and offloads large payloads to S3.
- **Worker tuning.** Size the sticky cache: Go `SetStickyWorkflowCacheSize`, Python `max_cached_workflows`, Java `workflowCacheSize`.

## 4. Other cons at scale

- **Single-workflow hot spots.** Signals share a lock with other state changes. Keep to about 5 signals per second per workflow; `BUSY_WORKFLOW` errors indicate contention ([Cloud limits](https://docs.temporal.io/evaluate/cloud/limits)).
- **Shards (self-hosted).** The shard count is chosen when the cluster is set up and "cannot be changed". Production clusters range from 1 to 128K shards, with about 1 History process per 500 shards ([Temporal server](https://docs.temporal.io/temporal-service/temporal-server)).
- **Persistence operations (self-hosted).**
  - The database holds five stores: tasks, mutable state, history, namespace metadata and visibility. It runs on Cassandra, MySQL or PostgreSQL ([persistence](https://docs.temporal.io/temporal-service/persistence)).
  - Elasticsearch or OpenSearch is recommended for high-volume visibility ([visibility](https://docs.temporal.io/self-hosted-guide/visibility)).
- **Determinism and versioning.**
  - Workflow code must be deterministic, and any LLM or tool call must run inside an activity.
  - A code change that affects in-flight workflows needs patching or worker versioning ([workflow definition](https://docs.temporal.io/workflow-definition)).
- **Cost on Cloud.**
  - Cloud bills per Action: starts, activity schedules and retries, timers, signals, queries, updates and heartbeats. Storage is billed separately ([actions](https://docs.temporal.io/evaluate/cloud/actions), [pricing](https://docs.temporal.io/cloud/pricing)).
  - Every LLM or tool activity costs at least one Action.
  - Dollar rates weren't collected.
- **Visibility queries.**
  - Cloud: 30 queries per second per namespace.
  - Self-hosted: 9,000 QPS per host by default (`system.visibilityPersistenceMax{Read,Write}QPS`).
- **Activity latency.**
  - Each activity costs a persisted schedule, then a poll and dispatch, then a persisted completion.
  - No primary source gives a per-activity overhead figure, so it is **unverified**.

## 5. Verdict for durable-agent-orchestrator

- **Not a blocker.** P0–P6 is about 7 phases, each with a few activities, signals and timers. That is far below the limits of 2,000 pending operations, 10,000 signals and 51,200 events.
- **The real risk is payload size.** Passing LangGraph state, prompts or tool output through activity inputs and results grows history fast. Store large content in S3 or Postgres and pass IDs through Temporal, with External Storage or a codec as a safety net.
- **Cheap insurance for long agent loops:** Continue-As-New, or one child workflow per phase.
- **LangGraph has a similar problem.**
  - A checkpointer "saves a snapshot of graph state at each super-step", plus per-task writes ([checkpointers](https://docs.langchain.com/oss/python/langgraph/checkpointers.md)).
  - Its persistence docs list "checkpoints growing unboundedly" as a common issue that raises latency and storage cost, and suggest pruning or a retention policy ([persistence](https://docs.langchain.com/oss/python/langgraph/persistence)).
  - Both systems store state repeatedly. Temporal enforces hard limits and documents mitigations, while LangGraph leaves pruning to you.
  - No LangGraph hard size limits were found, so that is **unverified**.
- **What stays your responsibility with Temporal:** determinism and versioning, and per-Action cost on Cloud. Self-hosting adds shard planning and running the database and visibility store.

## Sources

- https://docs.temporal.io/evaluate/cloud/limits
- https://docs.temporal.io/self-hosted-guide/defaults
- https://docs.temporal.io/workflow-execution/limits
- https://docs.temporal.io/troubleshooting/blob-size-limit-error
- https://docs.temporal.io/external-storage
- https://docs.temporal.io/workflow-execution/continue-as-new
- https://docs.temporal.io/sticky-execution
- https://docs.temporal.io/develop/worker-performance/configuration
- https://docs.temporal.io/ai/cookbook/agentic-loop-tool-call-openai-python
- https://docs.temporal.io/ai/cookbook/claim-check-pattern-python
- https://docs.temporal.io/evaluate/cloud/actions
- https://docs.temporal.io/cloud/pricing
- https://docs.temporal.io/temporal-service/temporal-server
- https://docs.temporal.io/temporal-service/persistence
- https://docs.temporal.io/self-hosted-guide/visibility
- https://docs.temporal.io/workflow-definition
- https://github.com/temporalio/temporal/blob/main/common/dynamicconfig/constants.go
- https://docs.langchain.com/oss/python/langgraph/checkpointers.md
- https://docs.langchain.com/oss/python/langgraph/persistence
