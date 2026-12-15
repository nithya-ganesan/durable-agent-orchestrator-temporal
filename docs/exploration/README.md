# Exploration: running the orchestrator in Docker, demos, and a Temporal comparison

Notes and artifacts from running this repo locally in Docker (`uv run langgraph up`, Agent Server on `:8123`), recording demos, and sketching how the same design would look on [Temporal](https://temporal.io). The Temporal diagrams here are the **proposed design**. It has since been implemented in [`temporal/`](../../temporal/README.md); see that README for the step mapping and where the code deviates from these diagrams.

## Diagrams

Each diagram comes as an editable SVG plus a 2× PNG.

| File | What it shows |
|---|---|
| [architecture-numbered.svg](architecture-numbered.svg) / [.png](architecture-numbered.png) | [../architecture.svg](../architecture.svg) with numbered badges following one end-to-end run |
| [architecture-temporal.svg](architecture-temporal.svg) / [.png](architecture-temporal.png) | The same architecture on Temporal, with Temporal replacing the Agent Server |
| [architecture-temporal-numbered.svg](architecture-temporal-numbered.svg) / [.png](architecture-temporal-numbered.png) | The Temporal architecture, with the same step numbers as the Agent Server version |
| [architecture-compare.svg](architecture-compare.svg) / [.png](architecture-compare.png) | Both numbered architectures side by side, plus a strip of the main swaps |
| [workflow-steps.svg](workflow-steps.svg) / [.png](workflow-steps.png) | The 15 numbered steps of one run, each mapped to its file and function in `src/durable_orchestrator/`, with branch points |
| [workflow-steps-temporal.svg](workflow-steps-temporal.svg) / [.png](workflow-steps-temporal.png) | The same steps on Temporal. Each step has proposed code (implemented in `temporal/`), its LangGraph counterpart and a tag: same, changed, automatic, gone or new |
| [workflow-steps-compare.svg](workflow-steps-compare.svg) / [.png](workflow-steps-compare.png) | Both step diagrams side by side |

### Architecture: Agent Server vs Temporal

![Architecture comparison](architecture-compare.png)

### One run, step by step: Agent Server vs Temporal

![Workflow steps comparison](workflow-steps-compare.png)

## Demo recordings and scripts

| File | What it is |
|---|---|
| [durable-orchestrator-demo.mp4](durable-orchestrator-demo.mp4) / [.gif](durable-orchestrator-demo.gif) | Captioned terminal demo, about 95 s. It covers the approval gate, the timer gate, crash and resume, saga rollback, and a hard kill |
| [demo.cast](demo.cast) | The asciinema source of the terminal demo. Replay it with `asciinema play demo.cast` |
| [agent-server-docs-clip.mp4](agent-server-docs-clip.mp4) | Short clip of the Agent Server API docs page and thread state |
| [studio-walkthrough.mp4](studio-walkthrough.mp4) | Captioned LangGraph Studio walkthrough |
| [demo-talk-track.md](demo-talk-track.md) | Talk track, with one paragraph per scenario and a Studio section |
| [demo.sh](demo.sh) | The narrated script behind the terminal recording. Run it from the repo root: `TERM=xterm-256color ./docs/exploration/demo.sh` |
| [docker_demo.py](docker_demo.py) | Drives the Dockerized Agent Server through the scenarios: `uv run python docs/exploration/docker_demo.py gates\|crash\|saga` (set `LANGGRAPH_URL` if not `http://localhost:8123`) |

![Terminal demo](durable-orchestrator-demo.gif)

## Research

| File | What it is |
|---|---|
| [temporal-at-scale-research.md](temporal-at-scale-research.md) | Temporal at scale: history and payload limits, whether "larger context" is a real risk for LLM agents, documented mitigations, and a verdict for this repo |

## Running it yourself

```bash
cp .env.example .env              # needs LANGSMITH_API_KEY for the Agent Server image; never commit .env
uv sync --all-extras
uv run langgraph up --wait        # Agent Server + Postgres + Redis on http://localhost:8123
uv run python docs/exploration/docker_demo.py gates
```

To open LangGraph Studio, go to `https://smith.langchain.com/studio/?baseUrl=http://127.0.0.1:8123`. Safari blocks plain-HTTP localhost here, so use Chrome.
