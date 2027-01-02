# Load test of the v2 API

One run per mode on 2026-12-24 with `scripts/load_test.py`. The figures are **relative and conservative**:
the load generator, the API, the workers and the broker all shared one machine.

These runs were made with 2.0. The script writes rules of format 3 (its tumbling window alerts at every event, as 2.x
did) and has not been run again for 3.0; [Capacity](runtime.md#capacity) compares 3.0 with 2.1.0 on one machine, and
the numbers of the boards of the lab come with 3.0.0.

| | |
|---|---|
| Machine | Windows 11 Pro, Intel (family 6 model 186, 10 physical cores), 16 logical cores, 15.7 GiB RAM |
| Software | Python 3.12 (venv), uvicorn via `python -m patternstudio.api serve`, confluent-kafka 2, psutil 7.2.2 |
| Broker | one `apache/kafka:3.8.0` (KRaft) in Docker Desktop 29.10.2, port 29092 of the same host, not restarted |
| Client | the script, 8 threads, batches of 100 events, `httpx` keep-alive connections |
| Network | loopback, no TLS |

## Commands

```
python scripts/load_test.py --mode embedded
python scripts/load_test.py --mode kafka --bootstrap 127.0.0.1:29092 --ramp-step-s 30
```

The other flags (`--soak-s`, `--ramp-steps`, `--threads`, `--batch`, `--users`, `--soak-rate`,
`--skip-ramp`, `--no-fault`, `--session-timeout-ms`, ...) are in `--help`. The token is random per run.
The Kafka run creates its own topics (`ps-load-<run>-events|rules|alerts`: 4, 1 compacted and 3
partitions) and deletes them; two workers (`session.timeout.ms=6000`, `heartbeat.interval.ms=1000`,
default snapshot settings, a shared state directory) and the API (`PATTERNSTUDIO_API_EVENT_KEY_FIELDS=user`).

## Workload and how the alerts are counted

Five rules, all `partition_by: ["user"]` (so they also fit the Kafka co-partitioning contract):
a sequence *login then transfer within 60 s*; a tumbling-60 s window *count of `pay_fail` == 3*; two
simple filters (transfer above 980, logout in region `r7`); one filter with the safe regex
`^bot-[a-z]{2,8}-\d+$` on `ua` of `view` events. 5 000 users are split between the client threads, so
the events of one user keep their order. Unit mix: 80 % `view` (1 event), 4 % `login+transfer`, 2 %
three `pay_fail`, 14 % `logout`; about 6-8 % of the events give an alert.

`Oracle` in the script computes the exact alert count from the **accepted** events. Before each run
it is checked against the engine through `/v2/dry-run` (3 000 events, all five rules: identical
counts). A run is "exact" only if no event was rejected and no request failed; both runs were.

Since these runs, processing-time windows follow the worker's clock instead of the time of the event.
A burst of `pay_fail` that is processed after the minute in which it was sent counts in the next window,
so the count of that rule is now approximate (a few alerts more or less, mostly after a worker was
killed) and the script leaves it out of the Kafka totals.

A ramp step **passes** if accepted >= 95 % of offered, only 2xx answers, ingest p99 <= 1 s, no health
probe failed and health p99 <= 1 s (Kafka: also the alerts caught up within 30 s of the end of the step).
The knee is the last passing step; the soak runs at 70 % of its accepted rate.

## Embedded mode

Ramp, 60 s per step (`accepted/s`; ingest latency in ms; CPU is the API process in % of one core):

| Offered/s | Accepted/s | p50 | p95 | p99 | max | API CPU | Health p99 | Non-2xx |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 000 | 1 001 | 6.7 | 10.8 | 12.1 | 21 | 5 % | 26 | 0 |
| 2 000 | 2 001 | 7.0 | 10.9 | 12.4 | 42 | 12 % | 26 | 0 |
| 5 000 | 5 000 | 7.2 | 15.3 | 17.7 | 35 | 24 % | 27 | 0 |
| 10 000 | 9 997 | 5.6 | 13.4 | 20.3 | 116 | 32 % | 30 | 0 |
| 20 000 | 19 996 | 8.0 | 16.8 | 28.7 | 110 | 67 % | 91 | 0 |
| 40 000 | **29 245** | 26.2 | 32.1 | 40.0 | 179 | **98 %** | 85 | 0 |

The step of 20 000/s is the knee under the stated criteria. At 40 000/s offered the server delivered
29 245/s with its process at about one full core (single-threaded Python) and the client could not
keep up (121 batches late); latency stayed low and there were no errors, so the limit shows as
throughput saturation, not as errors. Because the ramp stopped at the first failing step, the
soak ran at 70 % of the last *passing* step, which is only about 48 % of the measured saturation.

Soak, 300 s at 13 998 events/s offered (4 199 009 events):

| | |
|---|---|
| Accepted | 13 997/s, 0 rejected, 0 non-2xx (no 429, 5xx, 503, no connection errors) |
| Ingest latency | p50 7.7 ms, p95 17.5 ms, p99 27.1 ms, max 172 ms (per-5 s p99 between 15 and 128 ms) |
| `/v2/health` (new connection every 0.5 s, 448 probes) | p50 4.8 ms, p95 26 ms, p99 31 ms, max 76 ms, 0 failures |
| API process | CPU avg 50 % (max 59 %) of one core; RSS 113.2 MB -> 114.5 MB (max 114.9) |
| Memory slope (after 60 s warm-up) | +0.11 MB/min (R² 0.18; halves +0.18 / +0.17): no leak seen |
| Alerts | expected 472 173 (whole run), `alerts_emitted_total` 472 173, SSE client received 472 173 |
| SSE client | 0 gap events, 0 missing `seq`, 0 duplicates; lag to event time p50 6.8 ms, p95 25 ms, p99 30 ms, max 177 ms |
| Machine CPU | avg 11 % overall; load generator 35 % of one core |

Per rule, all five matched the oracle exactly (seq 305 344, pay-fail 45 841, big-transfer 6 235,
watch-logout 53 317, bot-agent 61 436, for the whole run).

The health p95 of about 25 ms is a floor of the probe on this machine (it also shows at 500 events/s
and when idle), not a load effect: the probe opens a new connection each time. It did not grow
under the soak; at the 20 000/s step it reached 91 ms.

## Kafka mode (2 workers + API + 1 broker)

Ramp, 30 s per step. Drain = time after the step until all expected alerts were on the alerts topic.

| Offered/s | Accepted/s | Ingest p50 | p95 | p99 | API CPU | Worker CPU (w1 / w2) | Drain | Non-2xx |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 000 | 1 001 | 22.5 | 33.5 | 36.9 | 9 % | 4 / 4 % | 0.5 s | 0 |
| 2 000 | 2 001 | 20.5 | 31.5 | 35.0 | 18 % | 8 / 7 % | 0.5 s | 0 |
| 5 000 | 4 999 | 22.4 | 50.4 | 56.6 | 32 % | 16 / 19 % | 0.5 s | 0 |
| 10 000 | 9 993 | 22.3 | 43.2 | 61.0 | 42 % | 26 / 37 % | 0.5 s | 0 |
| 20 000 | 19 953 | 22.5 | 43.2 | 76.0 | 92 % | 61 / 74 % | 9 s | 0 |
| 40 000 | **27 822** | 26.0 | 46.9 | 77.0 | 111 % | 71 / 73 % | **32 s** | 0 |

Knee: 20 000/s (the API process is the first resource to saturate, then the two workers are at
about 70 % of a core each). At 40 000/s the API accepts 27.8k/s, and the alerts need 32 s to catch up.

Soak with fault, 300 s at 13 967 events/s (4 189 968 events):

| | |
|---|---|
| Accepted | 13 967/s, 0 non-2xx, 0 rejected |
| Ingest latency (broker-confirmed) | p50 23.0 ms, p95 47.5 ms, p99 78.9 ms, max 149 ms |
| `/v2/health` | p50 15 ms, p95 28 ms, p99 47 ms, max 64 ms, 0 failures (433 probes) |
| API process | CPU avg 62 % (max 73 %); RSS 109.3 -> 108.0 MB; slope +0.20 MB/min (R² 0.31): no leak seen |
| Alerts, whole run | expected 357 536; unique `match_id` on the alerts topic 357 536; **missing 0**, **unexpected 0**; messages 357 550, **14 duplicates** |
| Per rule | seq 228 700 (+7 dup), pay-fail 38 467 (+5), big-transfer 4 698 (+0), watch-logout 39 795 (+2), bot-agent 45 876 (+0); all complete |
| SSE client of the API | received 357 550 (every topic message), 0 `seq` gaps, 0 gap events |

Fault injection at the midpoint of the soak (t = 150 s): `worker1` (and its child process) was
killed (hard kill, no checkpoint, no leave-group); `worker3` was started 10.0 s later.

| | |
|---|---|
| Alerts per second before the kill | 751 (median e2e lag, event time to arrival on the topic: 164 ms) |
| Alerts per second, kill to +11 s | 200-500/s (about half), never zero: the surviving worker kept its partitions |
| +12 s to +23 s | 1 000-1 400/s (the backlog of the killed worker's partitions being replayed) |
| Back to baseline rate and latency | **22 s** after the kill (rate >= 80 % and median lag <= 2 s for 5 s) |
| Worst e2e lag after the kill | 10.6 s |
| Ingest during the fault | unaffected: 0 non-2xx, latency in the same range as before |
| Loss | **none**: every expected `match_id` arrived |
| Duplicates | 14 messages of 357 550 (0.004 %), same `match_id` (at-least-once; replay after the snapshot) |

Why the killed partitions only resumed at +12 s (about 2 s after the replacement joined), and not at the
6 s session timeout, was not investigated; the worker logs at INFO have only two lines. The recovery time therefore depends on the replacement start and on the session
timeout chosen here (6 s; the librdkafka default is longer, and so would be the stall).

The SSE lag across this run (p50 1.0 s, p95 12 s, p99 26 s) is mostly the backlog of the 40 000/s step
and the fault; the per-phase e2e figures above come from the alerts topic.

**State in a Kafka topic** (2026-12-25). The runs above kept the state in a directory. A shorter comparison, 90 s at
5 000 events/s without a fault, same machine, one run each: with `--state topic` (now the default) the SSE lag was
p50 17.0 ms, p95 40.9 ms, p99 52.6 ms, and with `--state directory` 17.1, 40.2 and 49.1 ms. No alert of the
exact rules was missing or repeated in either. The knee was not measured again.

## What this does NOT prove

- **One machine.** Client, API, workers and broker compete for the same 16 logical cores; real
  deployments would separate them (better) or have noisier neighbours (worse). Numbers are relative.
- **Loopback and no TLS.** No network latency, no proxy, no TLS cost, no load balancer.
- **Windows with Docker Desktop**: not Linux; the broker runs in a VM.
- **One broker**, replication factor 1, `acks` as the API sets them: no broker failure, no
  broker restart, no leader change.
- **Only simple rules.** No rules with large regular expressions or many conditions, no rule changes during load, no dry-runs, webhooks or many SSE clients (one was used).
- **Bounded state.** 5 000 users: engine state is bounded by design. Keys that keep coming were not tested here:
  see [Capacity](runtime.md#capacity) for what they cost in the workers, and `api.md` for the API.
- **A single 5-minute soak** per mode. A slope of 0.1-0.2 MB/min over 4 minutes excludes a leak of
  megabytes per minute, not a slow one over hours.
- The ramp stops at the first failing step and soaks at 70 % of the last passing one: the soak is
  at about half of the measured saturation (about 29 000/s), not near it.
- One fault, one kind (hard kill of one of two workers, replacement 10 s later); not a partition of
  the network, a slow worker, a broker pause or the API dying.
- Python-process throughput is bound by one core per process (API, each worker): scaling the Kafka
  mode means more workers and partitions; the API ingest path is a single process either way.
- The processing-time windows used here depend on the wall clock in the workers; a stall longer than
  60 s would change what the sequence rule matches. The run never had such a stall.
