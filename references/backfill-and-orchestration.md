# Backfill and orchestration

## Backfill arithmetic
- Days in window = end minus start, plus one. 2025-01-01 to 2026-12-07 is 706 days.
- Batches = ceiling of days divided by `batch_days`. At 7 days per batch, 706 days is 101 batches.
- Rounds = ceiling of batches divided by `max_parallel`. At 4 in parallel, 101 batches is 26 rounds.
- TB scanned for the window = days times the average TB per day, from the probe.
- Cost in USD = TB scanned times the price per TB.

Worked example: the probe shows 0.03 TB per day for the source. Over 706 days that is about 21 TB. A batch that reads only its own partitions scans the same total once. A batch that reads the full source for every batch scans 101 times more. The spec states which one applies, and the estimate uses it.

## Backfill order and safety
1. Write to a shadow table or a temporary partition, not the live table.
2. Compare row counts and key counts per batch with the source. Stop on a mismatch above 0.1 percent.
3. Swap the shadow in, or move the batch into the live table, after the last batch passes.
4. Run the live pipeline for the window after the backfill, to pick up anything the backfill missed.

## Orchestration patterns
- Extract, then load, then transform, then quality, then publish. Each arrow is a dependency in `depends_on`.
- Put the quality gate before publish. A failed gate stops the publish task, not the load.
- Fan out per source, then fan in at the merge. Fan-out width is capped by `max_parallel`.
- Keep the DAG flat. A task that runs another DAG hides the dependency from the reader.

## Retry and timeout defaults
| Task type | Retries | Backoff | Timeout |
|---|---|---|---|
| Extract from API | 3 | exponential from 30 s, capped at 5 min, with jitter | 20 min |
| Extract from database | 2 | 60 s fixed | 30 min |
| Load into warehouse | 3 | exponential from 60 s | 45 min |
| Transform | 1 | 120 s | 60 min |
| Quality check | 0 | none | 15 min |
| Publish | 0 | none, it must be idempotent | 10 min |

A retry is only safe when the task is idempotent. Publish has zero retries because a second publish of a partly built table is harder to undo.

## Freshness math
- Worst-case freshness = schedule interval + run duration + queue wait.
- Example: schedule 60 minutes, run 20 minutes, queue wait 5 minutes, worst case 85 minutes.
- Target 90 minutes passes with 5 minutes to spare. A target of 60 minutes fails, because the worst case is above it.
- Measure the real run duration over 14 days and take the 95th percentile. Use that number, not the one you hoped for.

## Scheduling around consumers
- Start the run after the upstream source has finished its own load. Read the source's published time, not a fixed guess.
- A consumer that reads at 06:00 needs the table ready by 05:30 with a margin. Write the deadline in the spec.
