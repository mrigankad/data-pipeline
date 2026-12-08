# pipeline.json field guide

Every top-level key below is read by `scripts/check_pipeline_spec.py`. Keys marked required must be present. Others add points to the score when present and are a WARN when missing.

## name, owner, description
- `name`: snake_case, unique, matches the orchestrator job name. Required.
- `owner`: a team name, not a person. Required.
- `description`: one sentence on what the pipeline produces.

## sources (required, non-empty list)
Each source has:
- `name`: the source name as the catalogue knows it.
- `type`: one of `api`, `cdc`, `file`, `stream`, `db_snapshot`.
- `owner`: the producing team. Required per source.
- `contract`: an object with `version` (string), `compatibility` (`backward`, `forward`, `full` or `none`), `required_fields` (list), and `breaking_change_notice_days` (integer).

`compatibility: none` is a FAIL. Use `backward` for most feeds.

## ingestion (required)
- `mode`: `full`, `incremental`, `cdc` or `stream`.
- `watermark_column`: required for `incremental` and `cdc`.
- `lookback_days`: integer 1 or more for `incremental` and `cdc`. Derived from the measured lag.

## idempotency (required)
- `key`: list of column names that identify one row. Required, non-empty.
- `strategy`: `merge`, `overwrite_partition` or `append_dedup`. A plain `append` is a FAIL.

## partitioning (required)
- `column`: the event-time column. Must not be `loaded_at`, `ingested_at` or `load_time`.
- `granularity`: `day` or `hour`.
- `pruning_filter`: optional text, the filter that makes a query scan fewer partitions.

## backfill (required)
- `start`, `end`: ISO dates `YYYY-MM-DD`. `start` must not be after `end`.
- `batch_days`: integer from 1 to 90.
- `max_parallel`: integer from 1 to 32.
- `est_tb_scanned` and `price_per_tb_usd`: numbers. Needed for the cost line.

## orchestration (required)
- `tool`: name of the orchestrator, for example `airflow`, `dagster`, `prefect`, or `cron`.
- `schedule_minutes`: integer. The run interval.
- `tasks`: non-empty list. Each task has `id` (unique), `depends_on` (list of task ids that exist), `retries` (integer 0 to 5) and `timeout_minutes` (positive number).

## freshness_sla (required)
- `target_minutes`: positive number.
- `percent_of_hours`: number above 0 and at most 100.
- `measured_by`: the expression or table that gives freshness, for example `max(loaded_at)`.

The checker fails when `orchestration.schedule_minutes` is larger than `freshness_sla.target_minutes`.

## alerts (required, list)
Each alert has `name`, `kind` (`freshness`, `volume`, `failure`, `schema` or `quality`), `threshold` (text with a number), and `channel`.
The list must cover `freshness`, `volume` and `failure` to score OK.

## outputs (list)
Each output has `table`, `grain` (one sentence) and `consumers` (non-empty list).

## quality (object)
- `checks`: list of check names such as `not_null:order_id` or `unique:order_id`.
- `quarantine_table`: the table that receives bad rows.
- `max_fail_pct`: number, the failure rate that fails the run.

## cost (object)
- `tb_scanned_per_run`: number.
- `price_per_tb_usd`: number.
- `runs_per_month`: integer.

## lineage (object)
- `upstream`: list of source and table names, in order.
- `downstream`: list of consumer names.

## retention (object)
- `raw_days`, `staging_days`, `marts_days`: integers.

## Example fragment

```json
"ingestion": {"mode": "incremental", "watermark_column": "updated_at", "lookback_days": 3},
"idempotency": {"key": ["order_id", "status_seq"], "strategy": "merge"},
"partitioning": {"column": "event_date", "granularity": "day"}
```
