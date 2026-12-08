# Ingestion modes

Pick the lightest mode that meets the freshness target. Each mode below names the idempotency key it needs and the failure it must survive.

## full
Read the whole source every run and replace the target.
- Use when: the source is small (under about 1 GB), has no reliable watermark, or hard deletes must disappear.
- Idempotency: overwrite the full target in one transaction. Key is the business key, used only for a check.
- Watch for: cost that grows with history. Write TB scanned per run and the monthly total.

## incremental
Read rows changed since a watermark, with a lookback.
- Use when: the source has a reliable `updated_at` and deletes are rare or soft.
- Watermark: max of the watermark column actually loaded, stored after commit.
- Lookback: measured from the lag between event time and arrival. Reprocess that window every run.
- Idempotency: merge on the business key. A row changed twice in one window keeps the latest version.
- Watch for: a watermark set by the wall clock, and clock skew between the source and the job.

## cdc (change data capture)
Read the change log from the source database.
- Use when: deletes must be seen, or the source updates the same row many times a minute.
- Order: apply changes in log order per key. Keep the log position in the control table.
- Idempotency: merge on the key with the log sequence as the version. A replay applies the same final state.
- Watch for: schema changes in the source, which break the log reader. Put the contract check before the apply.

## stream
Consume events continuously and write micro-batches or rows as they arrive.
- Use when: the freshness target is under about 15 minutes and batch cannot meet it, or the events drive an action.
- Delivery: at least once. Assume duplicates.
- Idempotency: dedup on an event id within a window, then merge. The window must cover the longest retry gap you measured.
- Late data: a watermark on event time with an allowed lateness in minutes. Events beyond it go to a late table.
- Watch for: operations cost. A stream adds a broker, consumers and on-call. Name who owns it.

## Choosing a mode
| Freshness target | Lateness | Deletes seen | Mode |
|---|---|---|---|
| 24 hours or more | any | not needed | full or incremental |
| 1 to 24 hours | low | not needed | incremental |
| 1 to 24 hours | any | needed | cdc |
| under 15 minutes | any | any | stream, or micro-batch if the SLA allows |

State the choice and the reason in one sentence in the spec.
