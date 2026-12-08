#!/usr/bin/env python3
"""Validate a pipeline spec (pipeline.json) written by the data-pipeline skill.

Usage:
    python -I check_pipeline_spec.py pipeline.json

Checks the required sections, source owners and contracts, ingestion mode and
watermark, idempotency key and strategy, partition column (never load time),
backfill window and batching, DAG references and cycles, retries and timeouts,
schedule against the freshness target, alert kinds, quality gate, cost,
retention, lineage, and that no secret value is written into the spec.

Each check prints OK, WARN or FAIL. Score: OK counts 1, WARN counts 0.5,
FAIL counts 0, over all checks, out of 100. A file that is not valid JSON
scores 0. Exit code is always 0.
"""
import argparse
import datetime
import json
import re

REQUIRED = ["name", "owner", "sources", "ingestion", "idempotency", "partitioning",
            "backfill", "orchestration", "freshness_sla", "alerts"]
OPTIONAL = ["outputs", "quality", "cost", "lineage", "retention"]
SOURCE_TYPES = {"api", "cdc", "file", "stream", "db_snapshot"}
INGEST_MODES = {"full", "incremental", "cdc", "stream"}
STRATEGIES = {"merge", "overwrite_partition", "append_dedup"}
LOAD_TIME_COLUMNS = {"loaded_at", "ingested_at", "load_time", "load_date", "processed_at"}
ALERT_KINDS = {"freshness", "volume", "failure", "schema", "quality"}
SECRET_VALUE = re.compile(
    r'"(password|passwd|api_key|apikey|secret|token)"\s*:\s*"[^"]{4,}"|://[^/\s:"]+:[^/\s@"]+@', re.I)
ISO_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def check_required(s):
    missing = [k for k in REQUIRED if k not in s]
    if missing:
        return "FAIL", f"required sections: missing {', '.join(missing)}"
    if not s.get("owner") or not s.get("name"):
        return "FAIL", "required sections: name and owner must be non-empty"
    return "OK", "required sections: all 10 present, name and owner set"


def check_optional(s):
    missing = [k for k in OPTIONAL if k not in s]
    if not missing:
        return "OK", "optional sections: outputs, quality, cost, lineage, retention present"
    return "WARN", f"optional sections: missing {', '.join(missing)}"


def check_sources(s):
    srcs = s.get("sources")
    if not isinstance(srcs, list) or not srcs:
        return "FAIL", "sources: list is empty or missing"
    bad_type = [x.get("name", "?") for x in srcs if x.get("type") not in SOURCE_TYPES]
    if bad_type:
        return "FAIL", f"sources: unknown type on {', '.join(map(str, bad_type))}"
    no_owner = [x.get("name", "?") for x in srcs if not x.get("owner")]
    if no_owner:
        return "WARN", f"sources: no owner on {', '.join(map(str, no_owner))}"
    return "OK", f"sources: {len(srcs)} with type and owner"


def check_contracts(s):
    srcs = s.get("sources") or []
    if not srcs:
        return "FAIL", "contracts: no sources to check"
    complete = partial = 0
    for x in srcs:
        c = x.get("contract") or {}
        if c.get("version") and c.get("required_fields"):
            complete += 1
        elif c:
            partial += 1
    if complete == len(srcs):
        return "OK", f"contracts: all {complete} sources have version and required fields"
    if complete + partial == 0:
        return "FAIL", "contracts: no source has a contract"
    return "WARN", f"contracts: {complete} complete, {len(srcs) - complete} incomplete"


def check_compatibility(s):
    srcs = s.get("sources") or []
    values = [(x.get("contract") or {}).get("compatibility") for x in srcs]
    if not values:
        return "FAIL", "compatibility: no sources"
    if any(v == "none" for v in values):
        return "FAIL", "compatibility: a source is set to none, so any change breaks the load"
    if all(v in ("backward", "full") for v in values):
        return "OK", "compatibility: backward or full on every source"
    if any(v is None for v in values):
        return "WARN", "compatibility: missing on at least one source"
    return "WARN", "compatibility: forward only on at least one source"


def check_ingestion(s):
    ing = s.get("ingestion") or {}
    mode = ing.get("mode")
    if mode not in INGEST_MODES:
        return "FAIL", f"ingestion: mode must be one of {sorted(INGEST_MODES)}, got {mode!r}"
    if mode in ("incremental", "cdc"):
        if not ing.get("watermark_column"):
            return "FAIL", f"ingestion: {mode} needs watermark_column"
        lb = ing.get("lookback_days")
        if not (is_int(lb) and lb >= 1):
            return "WARN", "ingestion: lookback_days missing or not an integer of 1 or more"
        return "OK", f"ingestion: {mode} with watermark {ing['watermark_column']} and {lb} day lookback"
    return "OK", f"ingestion: {mode}"


def check_key(s):
    key = (s.get("idempotency") or {}).get("key")
    if isinstance(key, list) and key and all(isinstance(k, str) and k for k in key):
        return "OK", f"idempotency key: {', '.join(key)}"
    return "FAIL", "idempotency: key is missing or empty"


def check_strategy(s):
    strat = (s.get("idempotency") or {}).get("strategy")
    if strat == "append":
        return "FAIL", "idempotency: plain append writes a retry twice, use merge or append_dedup"
    if strat in STRATEGIES:
        return "OK", f"idempotency strategy: {strat}"
    return "FAIL", f"idempotency: strategy must be one of {sorted(STRATEGIES)}"


def check_partition(s):
    part = s.get("partitioning") or {}
    col = part.get("column")
    if not col:
        return "FAIL", "partitioning: no column"
    if col in LOAD_TIME_COLUMNS:
        return "FAIL", f"partitioning: {col} is load time, reruns create new partitions"
    if part.get("granularity") not in ("day", "hour"):
        return "WARN", f"partitioning: column {col}, granularity should be day or hour"
    return "OK", f"partitioning: {col} by {part['granularity']}"


def check_window(s):
    bf = s.get("backfill") or {}
    start, end = bf.get("start", ""), bf.get("end", "")
    if not (isinstance(start, str) and isinstance(end, str) and ISO_DAY.match(start) and ISO_DAY.match(end)):
        return "FAIL", "backfill: start and end must be YYYY-MM-DD"
    try:
        d0 = datetime.date.fromisoformat(start)
        d1 = datetime.date.fromisoformat(end)
    except ValueError:
        return "FAIL", "backfill: start or end is not a real date"
    if d0 > d1:
        return "FAIL", "backfill: start is after end"
    return "OK", f"backfill window: {start} to {end}, {(d1 - d0).days + 1} days"


def check_batching(s):
    bf = s.get("backfill") or {}
    bd, mp = bf.get("batch_days"), bf.get("max_parallel")
    if not (is_int(bd) and 1 <= bd <= 90):
        return "FAIL", "backfill: batch_days must be an integer from 1 to 90"
    if not (is_int(mp) and 1 <= mp <= 32):
        return "FAIL", "backfill: max_parallel must be an integer from 1 to 32"
    return "OK", f"backfill batching: {bd} days per batch, {mp} in parallel"


def check_backfill_cost(s):
    bf = s.get("backfill") or {}
    if is_num(bf.get("est_tb_scanned")) and is_num(bf.get("price_per_tb_usd")):
        est = bf["est_tb_scanned"] * bf["price_per_tb_usd"]
        return "OK", f"backfill cost: about {est:.2f} USD from TB and price per TB"
    return "WARN", "backfill cost: est_tb_scanned and price_per_tb_usd are needed"


def tasks_of(s):
    return (s.get("orchestration") or {}).get("tasks") or []


def check_tasks(s):
    tasks = tasks_of(s)
    if not tasks:
        return "FAIL", "dag: no tasks"
    ids = [t.get("id") for t in tasks]
    if len(set(ids)) != len(ids) or any(not i for i in ids):
        return "FAIL", "dag: task ids must be unique and non-empty"
    known = set(ids)
    for t in tasks:
        for dep in t.get("depends_on") or []:
            if dep not in known:
                return "FAIL", f"dag: task {t['id']} depends on unknown task {dep}"
    return "OK", f"dag: {len(tasks)} tasks, all dependencies exist"


def check_acyclic(s):
    tasks = tasks_of(s)
    if not tasks:
        return "FAIL", "dag cycle: no tasks"
    deps = {t.get("id"): [d for d in (t.get("depends_on") or []) if d in {x.get("id") for x in tasks}]
            for t in tasks}
    indeg = {k: 0 for k in deps}
    for k, ds in deps.items():
        indeg[k] += len(ds)
    queue = [k for k, v in indeg.items() if v == 0]
    seen = 0
    while queue:
        node = queue.pop()
        seen += 1
        for k, ds in deps.items():
            if node in ds:
                indeg[k] -= 1
                if indeg[k] == 0:
                    queue.append(k)
    if seen != len(deps):
        return "FAIL", "dag cycle: the tasks depend on each other in a loop"
    return "OK", "dag cycle: none"


def check_task_limits(s):
    tasks = tasks_of(s)
    if not tasks:
        return "FAIL", "retries and timeouts: no tasks"
    for t in tasks:
        r, to = t.get("retries"), t.get("timeout_minutes")
        if r is not None and not (is_int(r) and 0 <= r <= 5):
            return "FAIL", f"retries: task {t.get('id')} has retries outside 0 to 5"
        if to is not None and not (is_num(to) and to > 0):
            return "FAIL", f"timeouts: task {t.get('id')} has a timeout that is not positive"
    missing = [t.get("id") for t in tasks if t.get("retries") is None or t.get("timeout_minutes") is None]
    if missing:
        return "WARN", f"retries and timeouts: missing on {', '.join(map(str, missing))}"
    return "OK", "retries and timeouts: set on every task"


def check_schedule(s):
    sched = (s.get("orchestration") or {}).get("schedule_minutes")
    target = (s.get("freshness_sla") or {}).get("target_minutes")
    if not (is_num(sched) and is_num(target)):
        return "WARN", "schedule vs SLA: schedule_minutes and target_minutes are needed"
    if sched <= target:
        return "OK", f"schedule vs SLA: every {sched} minutes inside a {target} minute target"
    return "FAIL", f"schedule vs SLA: every {sched} minutes cannot meet a {target} minute target"


def check_sla(s):
    sla = s.get("freshness_sla") or {}
    t, p, m = sla.get("target_minutes"), sla.get("percent_of_hours"), sla.get("measured_by")
    if not (is_num(t) and t > 0 and is_num(p) and 0 < p <= 100 and m):
        if not sla:
            return "FAIL", "freshness SLA: missing"
        return "WARN", "freshness SLA: needs target_minutes, percent_of_hours and measured_by"
    return "OK", f"freshness SLA: {t} minutes for {p} percent of hours, measured by {m}"


def check_alerts(s):
    alerts = s.get("alerts") or []
    kinds = {a.get("kind") for a in alerts if isinstance(a, dict)}
    need = {"freshness", "volume", "failure"}
    have = need & kinds
    if len(have) == 3:
        msg = "alerts: freshness, volume and failure covered"
        if any(not a.get("threshold") for a in alerts):
            return "WARN", "alerts: covered, but some alert has no threshold"
        return "OK", msg
    if len(have) == 2:
        return "WARN", f"alerts: missing {', '.join(sorted(need - have))}"
    return "FAIL", "alerts: need at least freshness, volume and failure kinds"


def check_quality(s):
    q = s.get("quality") or {}
    checks, qt, mf = q.get("checks"), q.get("quarantine_table"), q.get("max_fail_pct")
    if isinstance(checks, list) and checks and qt and is_num(mf):
        return "OK", f"quality gate: {len(checks)} checks, quarantine {qt}, fails above {mf} percent"
    return "WARN", "quality gate: needs checks, quarantine_table and max_fail_pct"


def check_outputs(s):
    outs = s.get("outputs") or []
    if not outs:
        return "WARN", "outputs: none named"
    no_consumer = [o.get("table", "?") for o in outs if not o.get("consumers")]
    if no_consumer:
        return "WARN", f"outputs: no consumer for {', '.join(map(str, no_consumer))}"
    return "OK", f"outputs: {len(outs)} with consumers"


def check_cost(s):
    c = s.get("cost") or {}
    if is_num(c.get("tb_scanned_per_run")) and is_num(c.get("price_per_tb_usd")) and is_int(c.get("runs_per_month")):
        per_run = c["tb_scanned_per_run"] * c["price_per_tb_usd"]
        return "OK", f"cost: {per_run:.2f} USD per run, {per_run * c['runs_per_month']:.2f} USD per month"
    return "WARN", "cost: needs tb_scanned_per_run, price_per_tb_usd and runs_per_month"


def check_retention(s):
    r = s.get("retention") or {}
    if is_int(r.get("raw_days")) and is_int(r.get("marts_days")):
        return "OK", f"retention: raw {r['raw_days']} days, marts {r['marts_days']} days"
    return "WARN", "retention: raw_days and marts_days are needed as integers"


def check_lineage(s):
    lin = s.get("lineage") or {}
    up, down = lin.get("upstream"), lin.get("downstream")
    if up and down:
        return "OK", f"lineage: {len(up)} upstream and {len(down)} downstream named"
    return "WARN", "lineage: upstream and downstream lists are needed"


def check_secrets(raw):
    hit = SECRET_VALUE.search(raw)
    if hit:
        return "FAIL", "secrets: a password, token or key value is written in the spec"
    return "OK", "secrets: none written, connections are referenced by name"


def run(raw, s):
    checks = [check_required, check_optional, check_sources, check_contracts, check_compatibility,
              check_ingestion, check_key, check_strategy, check_partition, check_window, check_batching,
              check_backfill_cost, check_tasks, check_acyclic, check_task_limits, check_schedule,
              check_sla, check_alerts, check_quality, check_outputs, check_cost, check_retention,
              check_lineage]
    res = [fn(s) for fn in checks]
    res.append(check_secrets(raw))
    return res


def score(res):
    ok = sum(1 for st, _ in res if st == "OK")
    warn = sum(1 for st, _ in res if st == "WARN")
    return round(100 * (ok + 0.5 * warn) / len(res))


def main():
    ap = argparse.ArgumentParser(description="Validate a pipeline spec (pipeline.json).")
    ap.add_argument("spec", help="path to pipeline.json")
    args = ap.parse_args()
    try:
        with open(args.spec, encoding="utf-8") as fh:
            raw = fh.read()
    except OSError as exc:
        print(f"Could not read {args.spec}: {exc}")
        print("Score: 0/100")
        return 0
    try:
        spec = json.loads(raw)
        if not isinstance(spec, dict):
            raise ValueError("top level must be a JSON object")
    except ValueError as exc:
        print(f"FAIL spec is not a JSON object: {exc}")
        print("Score: 0/100")
        return 0

    res = run(raw, spec)
    print(f"Pipeline spec check: {args.spec}")
    print()
    for status, msg in res:
        print(f"[{status:<4}] {msg}")
    ok = sum(1 for st, _ in res if st == "OK")
    warn = sum(1 for st, _ in res if st == "WARN")
    fail = sum(1 for st, _ in res if st == "FAIL")
    print()
    print(f"OK {ok}  WARN {warn}  FAIL {fail}  of {len(res)} checks")
    print(f"Score: {score(res)}/100")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
