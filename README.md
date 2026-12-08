<p align="center"><img src="assets/logo.png" width="88" alt="data-pipeline logo"></p>
<h1 align="center">data-pipeline</h1>
<p align="center">Designs batch or streaming pipelines: contract, idempotency key, partitions, backfill plan, DAG, freshness alerts.</p>
<p align="center"><a href="https://github.com/mrigankad/data-pipeline/releases"><img src="https://img.shields.io/github/v/release/mrigankad/data-pipeline?color=111111&label=release" alt="release"></a> <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-111111" alt="MIT"></a> <img src="https://img.shields.io/badge/python-3.8%2B-111111?logo=python&logoColor=white" alt="python"> <img src="https://img.shields.io/badge/Claude%20Code-skill-111111?logo=anthropic&logoColor=white" alt="Claude Code skill"></p>
<p align="center"><img src="assets/hero.png" alt="data-pipeline"></p>
## What it does
Designs a batch or streaming data pipeline as a validated spec: sources and their contracts, ingestion mode, idempotency key, partitioning, backfill plan, orchestration DAG, freshness SLA, alerts, quality gates, cost and retention. Writes the spec as pipeline.json and checks it with a script that validates the fields, the DAG and the SLA arithmetic, and scores it out of 100. Use when someone says "design a pipeline", "pipeline spec", "ingestion design", "batch job for this feed", "stream from this topic", "plan the backfill", or "orchestrate this load".

## How it works
1. **Scope gate.** Write the output tables, their grain, the consumers, the freshness target, and the volume in rows and GB per day. Stop if any is unknown.
2. **Probe each source.** Run a read-only probe, for example `head -n 5 orders.csv` or `SELECT count(*), max(updated_at) FROM orders`. Record the command and output in the notes.
3. **Write the contract.** Owner, version, required fields and compatibility for each source. Use `references/spec-fields.md`.
4. **Choose the ingestion mode and the idempotency key.** Pick the lightest mode that meets the SLA. Write the key and the strategy.
5. **Set partitioning and lookback.** Partition by event time. Measure the lateness from the probe, then set the lookback.
6. **Plan the backfill.** Window, batch days, parallel cap, estimate in TB and USD. Use `references/backfill-and-orchestration.md`.
7. **Write the DAG and the SLA.** Every task has dependencies, retries and a timeout. The schedule fits inside the freshness target. Add the alerts and the quality gate.
8. **Write `pipeline.json`** and run `python -I scripts/check_pipeline_spec.py pipeline.json`. Fix every FAIL. Read each WARN and keep it only with a reason. Run again until there are no FAILs and the score is at least 90.
9. **Return** the spec path, the probe evidence, the checker output and the status line.

## Install
```sh
git clone https://github.com/mrigankad/data-pipeline ~/.claude/skills/data-pipeline
```
Restart Claude Code, then ask for it by name or run `/data-pipeline`.

## Check the output
Every run ends with a checker pass. You can also run it yourself, no dependencies:
```sh
python scripts/check_pipeline_spec.py scripts/examples/pipeline.bad.json
```

## The rules (16)
| # | Rule |
|---|---|
| 1 | Scope before the DAG |
| 2 | Evidence for every claim |
| 3 | Every source has an owner and a contract |
| 4 | Pick the lightest ingestion mode the SLA needs |
| 5 | Name the idempotency key and the strategy |
| 6 | Partition by event time, never by load time |
| 7 | Lookback comes from measured lateness |
| 8 | Backfill is sized before it runs |
| 9 | Every task has dependencies, retries and a timeout |
| 10 | The schedule fits inside the freshness target |
| 11 | Alerts cover freshness, volume and failure |
| 12 | A quality gate runs before publish |
| 13 | Cost per run and per month is written down |
| 14 | Retention is set per layer |
| 15 | Lineage and consumers are listed |
| 16 | Secrets are referenced, never written |

Full rules with examples are in [SKILL.md](SKILL.md).

## Repo layout
| Path | What |
|---|---|
| `SKILL.md` | the skill Claude loads |
| `references/backfill-and-orchestration.md` | backfill and orchestration |
| `references/ingestion-modes.md` | ingestion modes |
| `references/spec-fields.md` | spec fields |
| `scripts/check_pipeline_spec.py` | output checker |

## Part of a set
One of a family of Claude Code skills that ship with a checker and a designed README. See also [humanize](https://github.com/mrigankad/humanize).

## Contributing
See [CONTRIBUTING.md](CONTRIBUTING.md).

## License
[MIT](LICENSE)
