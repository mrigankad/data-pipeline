---
name: data-pipeline
description: |
  Designs a batch or streaming data pipeline as a validated spec: sources and their contracts, ingestion mode, idempotency key, partitioning, backfill plan, orchestration DAG, freshness SLA, alerts, quality gates, cost and retention.
  Writes the spec as pipeline.json and checks it with a script that validates the fields, the DAG and the SLA arithmetic, and scores it out of 100.
  Use when someone says "design a pipeline", "pipeline spec", "ingestion design", "batch job for this feed", "stream from this topic", "plan the backfill", or "orchestrate this load".
metadata:
  version: "1.0.0"
---

# Data pipeline

## Why it exists
A pipeline spec is cheap to write and expensive to fix after the first run. The gaps that cause incidents are small and repeat: a source with no owner, a task with no retry, a schedule slower than the freshness promise, a partition on load time, and a backfill nobody sized. This skill makes the spec complete before the first DAG is written, and makes the spec itself the thing that gets checked.

The workflow has three parts:
- **Scope first.** Sources, consumers and the freshness target are known before any design choice.
- **Evidence for every claim.** A claim about a source, a volume or a schema is backed by a command and its output.
- **The spec is the artifact.** `pipeline.json` is validated by the checker, and the code follows it.

## Working rules
- Scope gate: name the sources, the output tables, the consumers, the freshness target in minutes and the daily volume. If a source or the freshness target is missing, stop and ask.
- Every claim about a source (row count, schema, lateness, duplicates) carries the command that produced it and the output, pasted in short form.
- Do not add a stream, a second store or a new orchestrator unless the freshness target needs it.
- Secrets are named, never written. The spec refers to a connection by name in the secret store.
- The run ends with one status line: DONE, DONE_WITH_CONCERNS or BLOCKED.

## How to work
1. **Scope gate.** Write the output tables, their grain, the consumers, the freshness target, and the volume in rows and GB per day. Stop if any is unknown.
2. **Probe each source.** Run a read-only probe, for example `head -n 5 orders.csv` or `SELECT count(*), max(updated_at) FROM orders`. Record the command and output in the notes.
3. **Write the contract.** Owner, version, required fields and compatibility for each source. Use `references/spec-fields.md`.
4. **Choose the ingestion mode and the idempotency key.** Pick the lightest mode that meets the SLA. Write the key and the strategy.
5. **Set partitioning and lookback.** Partition by event time. Measure the lateness from the probe, then set the lookback.
6. **Plan the backfill.** Window, batch days, parallel cap, estimate in TB and USD. Use `references/backfill-and-orchestration.md`.
7. **Write the DAG and the SLA.** Every task has dependencies, retries and a timeout. The schedule fits inside the freshness target. Add the alerts and the quality gate.
8. **Write `pipeline.json`** and run `python -I scripts/check_pipeline_spec.py pipeline.json`. Fix every FAIL. Read each WARN and keep it only with a reason. Run again until there are no FAILs and the score is at least 90.
9. **Return** the spec path, the probe evidence, the checker output and the status line.

## Output spec
- **pipeline.json**: the spec with these top-level keys: `name`, `owner`, `sources`, `ingestion`, `idempotency`, `partitioning`, `backfill`, `orchestration`, `freshness_sla`, `alerts`, `outputs`, `quality`, `cost`, `lineage`, `retention`.
- **Evidence notes**: one block per source with the probe command and its output.
- **Checker output**: the full result, with the score, and each WARN kept with one sentence.
- **Open questions**: numbered, with an owner.
- **Status line**: `DONE`, `DONE_WITH_CONCERNS` (name each concern) or `BLOCKED` (name the missing input).

## 1. Scope before the DAG
Before: "Build a pipeline for orders" with no consumer and no freshness target.
After: "orders_daily feeds the finance dashboard, 90-minute freshness, 1.2 million rows a day."
Stop when the consumer or the target is missing.

## 2. Evidence for every claim
Before: "The source is mostly unique."
After: `SELECT count(*), count(DISTINCT order_id) FROM orders_stage` returned `1204331, 1204309`, so 22 duplicates per day.
A claim without a command and output is an open question.

## 3. Every source has an owner and a contract
Before: a source named by its database table only.
After: `orders.v3`, owner Checkout team, required `order_id, status, updated_at`, compatibility backward, 14 days notice for breaking changes.
The checker fails a source with no owner.

## 4. Pick the lightest ingestion mode the SLA needs
Before: streaming from the first day because it sounds fresher.
After: an hourly incremental load meets a 90-minute target with two tasks. CDC is named only when deletes must be seen.
Modes are `full`, `incremental`, `cdc` and `stream`.

## 5. Name the idempotency key and the strategy
Before: "the job upserts rows".
After: key `[order_id, status_seq]`, strategy `merge`. A rerun of the same window leaves the same row count.
Strategy is one of `merge`, `overwrite_partition` or `append_dedup`. A plain append is not allowed.

## 6. Partition by event time, never by load time
Before: partition column `loaded_at`, so every rerun writes to a new partition.
After: partition column `event_date`, granularity `day`, and a pruning filter in the spec.
The checker fails a partition on `loaded_at`, `ingested_at` or `load_time`.

## 7. Lookback comes from measured lateness
Before: "reprocess the last few days".
After: p99 lag of 2.3 days over 30 days, so `lookback_days: 3`.
The lookback is a number in the spec, and the probe shows where it came from.

## 8. Backfill is sized before it runs
Before: "backfill from the start".
After: window 2025-01-01 to 2026-12-07, 7-day batches, 4 in parallel, 2.1 TB estimated, 5 USD per TB.
The checker fails a window that ends before it starts.

## 9. Every task has dependencies, retries and a timeout
Before: a DAG of three tasks with no retry and no timeout.
After: `load` depends on `extract`, has `retries: 3` and `timeout_minutes: 30`, and the DAG has no cycle.
The checker fails a dependency on an unknown task and any cycle.

## 10. The schedule fits inside the freshness target
Before: hourly schedule with a 45-minute run and a 30-minute SLA.
After: schedule 60 minutes, run 20 minutes, SLA 90 minutes, so the worst case is 80 minutes.
The checker fails when `schedule_minutes` is larger than `target_minutes`.

## 11. Alerts cover freshness, volume and failure
Before: one alert on job failure.
After: freshness alert at 120 minutes, row count outside 0.7 to 1.3 times the baseline, and failure on any non-finished run.
Each alert has a kind and a threshold.

## 12. A quality gate runs before publish
Before: the table is published and tested afterwards.
After: not-null and unique checks run on staging. Bad rows go to a quarantine table. The run fails above 0.5 percent.
The spec names the checks and the quarantine table.

## 13. Cost per run and per month is written down
Before: no cost line.
After: 0.6 TB per run at 5 USD per TB, about 3 USD per run, about 90 USD per month for an hourly job.
The checker warns when either cost number is missing.

## 14. Retention is set per layer
Before: "keep everything".
After: raw 90 days, staging 30 days, marts 1095 days, written as integers in the spec.
Deletion requests are a separate line in the design, not a manual step.

## 15. Lineage and consumers are listed
Before: outputs with no downstream readers.
After: `orders.v3 -> stg_orders -> fct_orders -> mart_revenue`, consumers listed by name.
An output with no consumer is a WARN until someone names one.

## 16. Secrets are referenced, never written
Before: a connection string with a password in the spec.
After: `"connection": "secret://warehouse/orders_reader"`.
Any value that looks like a password or key is a FAIL in review.

## Questions to ask before the spec
- Which table does a consumer read, at what hour, and what happens if it is late?
- What is one row of the source, and which key says a row is the same row again?
- Which source column means "changed", and is it set by the producer or by the database?
- What is the largest backfill anyone will ask for, in days and in TB?
- Who gets paged at 3 a.m., and does that person own the source or the pipeline?

## Red flags in a spec
- A source with no owner, or an owner that is a person's name rather than a team.
- A partition on a load time, or no partition at all on a table over 1 GB a day.
- A schedule that is equal to or longer than the freshness target.
- Retries on a task that is not idempotent, or a publish task with retries and no key.
- A backfill with no window, no batch size or no estimate.

## When not to act
- The job is a one-off export with no schedule and no consumer. Write three lines and skip the SLA and backfill sections.
- The request is only about one SQL query. Use the data-model or sql skill instead.
- The source is a vendor feed with no contract and no owner. Write the questions for the vendor, and mark the contract as blocked.
- The freshness target is unknown and the consumer cannot be reached. Produce a draft spec and mark the status BLOCKED.

## What to return
- The path to `pipeline.json` and the evidence notes.
- The checker output with the score, for example "Score: 95/100".
- Each WARN kept, with one sentence on why.
- The open questions with owners.
- The status line.

## References
- `references/spec-fields.md`: every field in `pipeline.json`, its type, allowed values, and an example.
- `references/backfill-and-orchestration.md`: backfill arithmetic, DAG patterns, retry and timeout defaults, and freshness math.
- `references/ingestion-modes.md`: full, incremental, CDC and stream, with the idempotency key each one needs.
- `scripts/check_pipeline_spec.py`: dependency-free checker for `pipeline.json`. Samples are in `scripts/examples/`.
