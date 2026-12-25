# Major revision experiments

> These are the benchmarks of **v1** (Flink). Those of v2 are in [docs/load-test.md](../../docs/load-test.md)
> and [docs/decisions](../../docs/decisions).

This folder now includes the minimum reproducible experiments needed to answer the main reviewer concerns with data instead of only discussion.

## 1. Distributed / multi-worker validation

Purpose:
Measure whether PatternStudio keeps working with topic partitioning and Flink parallelism greater than 1.

Suggested setup:

```powershell
$env:EVENT_TOPIC_PARTITIONS="4"
$env:RULES_TOPIC_PARTITIONS="1"
$env:ALERT_TOPIC_PARTITIONS="4"
$env:JOB_PARALLELISM="4"
$env:TASK_SLOTS="4"
docker compose -f docker-compose.yml up --build -d
```

Notes:
- `flink_job/job.py` now respects `JOB_PARALLELISM`.
- The compose files now allow topic partition counts through environment variables.
- For a real multi-node run, reuse `docker-compose-master.yml` and `docker-compose-slave.yml` with `JOB_PARALLELISM > 1`.

## 2. Rule-update latency during load

Purpose:
Quantify the delay between creating a rule and observing its first matching alert.

Run:

```powershell
python tests/benchmarks/rule_update_latency.py --api-url http://localhost:8000 --broker 127.0.0.1:9092
```

Output:
- `tests/benchmarks/rule_update_latency_result.json`

Recommended protocol:
- Execute at least 10 repetitions for each deployment mode: single-node (`JOB_PARALLELISM=1`) and distributed (`JOB_PARALLELISM=4`).
- Report median, P95 and max.

## 3. NL to IR accuracy

Purpose:
Evaluate the most novel part of the system: natural-language translation into a validated intermediate representation.

Run:

```powershell
python tests/benchmarks/nl_translation_eval.py --api-url http://localhost:8000
```

Output:
- `tests/benchmarks/nl_translation_eval_results.json`

Reported metrics:
- exact match rate
- structural match rate
- average manual corrections per prompt

## 4. Static baseline

Purpose:
Estimate the incremental cost of runtime dynamism against a fixed-rule Flink baseline for the simple-rule benchmark used in the paper.

Prepare the rule file:

```powershell
python tests/benchmarks/prepare_static_rules.py --rules 250 --output tests/benchmarks/static_rules.json
```

Suggested job submission:

```powershell
docker exec -it patternstudio-jobmanager-1 ./bin/flink run -m jobmanager:8081 -p 4 -d -py /opt/flink/static_simple_job.py
```

Practical note:
- Mount or copy `tests/benchmarks/static_rules.json` as `/opt/flink/static_rules.json` in the Flink container before launching the baseline.
- The static baseline only targets the simple-rule workload used by `tests/benchmarks/benchmark.py`, which is the fairest apples-to-apples comparison for the current manuscript.

## 5. What to report in the revised paper

Minimum additions recommended:
- throughput/latency/resource tables for `parallelism=1` vs `parallelism=4`
- rule-update latency table with median/P95
- NL→IR accuracy table
- dynamic vs static baseline throughput comparison
- explicit statement that the current edge claim targets edge/near-edge gateways, not tiny MCU-class devices
