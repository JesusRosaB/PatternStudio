# Changelog

## 2.0.0 (unreleased, currently 2.0.0.dev0)

A rewrite. The engine no longer needs Apache Flink: it is a Python package, `patternstudio`, that runs
inside a program, as one server, or as several workers over Kafka.

### Added

- **Rules, version 2** (`patternstudio.ir`): sequences with repeated and forbidden steps, tumbling, sliding
  and session windows, `all_of` and `any_of`, nested conditions, references to an earlier event,
  partitioning by several fields, cooldowns, and processing or event time.
- **Engine** (`patternstudio.engine`) in pure Python, usable as a library, with state that can be saved and
  restored.
- **Kafka workers** (`patternstudio.runtime`): one engine per partition, snapshots, recovery after a crash,
  rules changed while events flow, and alerts delivered at least once with a stable `match_id`.
- **HTTP API** under `/v2` (`patternstudio.api`): rules with versions, validation, explanation, dry-run on
  past events, ingestion, alerts by query, live stream and webhook, metrics. Every route but the health
  check needs a token.
- **Python client** (`patternstudio.sdk`).
- **Rules from natural language** through a replaceable provider, off by default, and rules explained in
  English and Spanish.
- A check that refuses regular expressions that could take too long, and limits on every input.

### Changed from v1

- The rules of v1 are accepted by the API and converted. Some give different results on purpose:
  [docs/v1-compat-notes.md](docs/v1-compat-notes.md) lists the differences. The `join` type is not
  converted; write it as a sequence.
- The routes of v1 (`/patterns`, `/ws/alerts`) are not part of the v2 server.
- The web interface works only with v1.

### Security

- The Docker Compose files, those of v1 included, publish the ports of services without authentication on
  `127.0.0.1` only. A distributed v1 cluster needs some of them open, as its files explain.

## 1.0.0

The version on Apache Flink, with a web interface. See the tag
[`v1.0.0`](https://github.com/JesusRosaB/PatternStudio/tree/v1.0.0).
