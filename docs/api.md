# PatternStudio v2 API guide

The `/v2` API manages rules, takes events and serves alerts over HTTP. Status:
3.0.0b1. This guide covers what the contract cannot say; the contract itself (every
route, body and status) is [api/openapi.json](api/openapi.json). The server does not publish it at a
URL. The workers of the Kafka mode are described in [runtime.md](runtime.md).

Read [What is NOT verified](#what-is-not-verified) before relying on any of this in production.

## Start

From a clone (Python 3.12 or later):

```
pip install -e ".[api,sdk]"
export PATTERNSTUDIO_API_TOKENS=dev-token
python -m patternstudio.api serve --embedded --db rules.db
```

Then, in another terminal, `PATTERNSTUDIO_TOKEN=dev-token python examples/api_quickstart.py` walks
through validate, explain, dry-run, create, ingest and alerts. To match events without any server,
see `examples/embedded_library.py`.

| | Embedded (`--embedded`) | Kafka (`--bootstrap HOST:PORT`) |
|---|---|---|
| Matching | in the API process | separate workers, `python -m patternstudio.runtime worker` |
| Engine state | in memory; with `--db` also in the file, every 5 s and at a stop ([One server](#one-server)) | worker snapshots |
| Extra | `api` | `api`, `kafka` |
| Use for | tests, one node, trying things out | several workers, isolation from slow rules |

For the compose stack `HOST:PORT` is `127.0.0.1:29092` from the host. Do not use `localhost`: it can
resolve to `::1` first, where the broker does not listen.

`serve` options: `--host` (127.0.0.1), `--port` (8000), `--db`, and for Kafka `--events-topic
TOPIC[=STREAM]` (`patternstudio.events=default`) or, in its place, `--shared-events-topic TOPIC[=DEFAULT_STREAM]`
([several streams in one topic](#kafka-mode-which-rules-can-run)), `--rules-topic` (`patternstudio.rules`),
`--alerts-topic` (`patternstudio.alerts`), and `--tls-cert FILE --tls-key FILE`, which serve HTTPS only, TLS 1.2 at
least: the certificate in PEM form followed by its chain, and its key without a password. A file that cannot be read,
or a key that does not match the certificate, ends the start with code 1 and names the file; for a file that the
user may not read, also the user, the owner of the file and its mode. The files are read at
the start: restart after a renewal. On an address that is not loopback the API serves HTTPS only, see
[HTTPS](#https). Without `--db` or `PATTERNSTUDIO_API_DB` nothing persists: rules, streams, webhooks and alerts are
in memory and lost on exit, and the start log says so. With it they are kept: see [One server](#one-server).
`--config-topic` takes the place of the database: see [Several instances](#several-instances).

Exit codes: 0 clean stop, 1 failure, 2 invalid arguments or environment, 3 missing extra.

The compose file `docker-compose.runtime.yml` has an `api` service in Kafka mode. Set
`PATTERNSTUDIO_API_TOKENS` before starting it: there is no default token. The image contains the `ai`
extra, and the service passes on the variables of [AI generation](#ai-generation). The service serves HTTPS with
a certificate that the first start makes, of its own CA in `secrets/ca/api-ca.pem` ([Docker compose](runtime.md#docker-compose)).

### HTTPS

`serve` speaks plain HTTP only on a loopback address: `127.0.0.1` (the default), `::1`, or a name such as
`localhost` whose addresses are all loopback. Any other `--host`, `0.0.0.0` and `::` included, needs one of:

| Option | Serves |
|---|---|
| `--tls-cert FILE --tls-key FILE` | HTTPS with your certificate (a private CA, a public CA, ACME) |
| `--tls-self-signed` | HTTPS with a certificate that the API makes itself |
| `--insecure-http` | plain HTTP all the same, for a reverse proxy in front that ends TLS. Anyone on the way can read the tokens |

Without one, the start ends with code 2 and a message that names the three. Only one of them may be given.
With `--insecure-http` the start log warns.

`--tls-self-signed` keeps an ECDSA P-256 key and a self-signed certificate in `--tls-dir DIR`, or without it in the
directory of `--db`: `api-selfsigned.key` (mode 600 on Linux and macOS) and `api-selfsigned.crt`. A kept key that
others may read is set to mode 600 again, with a warning. On Windows the mode does not say who can read a file: the
key gets the permissions (ACL) of its directory, so put `--tls-dir` in a directory that only the user of the API can
read. Two starts on one directory take turns through the file `api-selfsigned.lock`, so they never mix a pair.

The key and the certificate are made at the first start, and kept at the next ones. They are made again at a start when 30 days or fewer are left of the 365 that a
certificate is valid, when `--tls-name` names other names than the certificate has, or when the files do not hold a
certificate and its key. Without `--tls-name` a certificate with other names is kept: a container made anew has
another host name, and its clients would have to trust a new certificate.
`--tls-name NAME`, repeatable, gives the names and addresses of the certificate; a wildcard (`*`) is refused. Without it they are the name of the
machine and `localhost`. A name with letters beyond ASCII is written in its `xn--` form. **The certificate is renewed
only when the API starts.** A server that runs for longer serves it until it ends, and then clients refuse it; from 30
days before, the log warns once a day and the metric `certificate_days_left` shows the days left. Restart the API
within those 30 days.

Every start prints the file and the SHA-256 fingerprint of the certificate, as read back from the file that is served:

```
TLS: self-signed certificate /data/api-selfsigned.crt (made now) for api.example, localhost; SHA-256 fingerprint 35:E6:...:C6
```

A client trusts that certificate itself: copy the `.crt` file to it, compare its fingerprint with the one in the log
(`openssl x509 -in api-selfsigned.crt -noout -fingerprint -sha256`), and give it as the CA:

```python
from patternstudio.sdk import Client

with Client("https://api.example:8000", token, verify="api-selfsigned.crt") as client:
    client.whoami()
```

The address must be one of the names of the certificate. A browser shows a warning for it the first time.

The API image starts `serve --host=0.0.0.0 --tls-self-signed --tls-dir=/data --embedded --db=/data/rules.db` when it
is given no command: one server with its rules and its certificate in the volume `/data`. Give `--tls-name` with the
names that the clients use, because the name of a container is its id. Its health check tries HTTPS first, then plain
HTTP.

### Serving it yourself

`patternstudio.api.server.ApiServer` with the app **object** is the supported server; `serve` uses
it. It also closes silent and stalled connections, which plain uvicorn keeps for ever, but only with uvicorn's
`h11` protocol (`http="h11"`; `serve` sets it). Plain uvicorn waits for open requests before it ends
the alert streams, so one stream client can keep it from stopping. A program that calls `create_app` and serves dry-runs also needs an
`if __name__ == "__main__":` guard, because each dry-run starts a child process that imports the
main module again. Without the guard dry-runs answer 502 `dryrun_failed`.

On a stop signal `serve` waits for open requests for the dry-run timeout or `INGEST_TIMEOUT_S`, whichever
is longer, plus 5 s (15 s by default) and then stops the backend and the webhooks. In Kafka mode this takes up to `INGEST_TIMEOUT_S` for the
messages that are left, 10 s for the reader of the alerts and 2 s for the webhooks. So the grace period of
a container must be longer than `max(DRYRUN_TIMEOUT_S, INGEST_TIMEOUT_S) + INGEST_TIMEOUT_S + 17` seconds:
45 s with the defaults, 80 s with `INGEST_TIMEOUT_S=30`. With `--config-topic`, a signal that comes before the start is
complete ends it too, with exit code 0; it takes about 10 s if Kafka does not answer.

**Run one API process per database file.** The rule write lock, the embedded engine, the alert
buffer and the webhooks live in the process, so two processes on one file end up running different
rules.

### One server

With `--db FILE` (or `PATTERNSTUDIO_API_DB`) the SQLite file keeps the rules and their versions, the streams and the
webhooks, with how far each webhook was delivered. With `--embedded` it also keeps an **alert log**: the newest
`PATTERNSTUDIO_API_ALERT_LOG_MAX` alerts (10 000 by default; a write deletes the older ones).

- **The log first.** The engine's alerts are written to the log in batches, in one transaction each, and only then
  does anyone get them: `GET /v2/alerts`, the stream and the webhooks. An alert that a client or a receiver got is in
  the file. The first alert after a quiet time is written at once (within 50 ms); while alerts keep coming, a
  transaction begins at most every 100 ms and holds up to 5000 alerts, so an alert then waits up to about 100 ms plus
  one commit before anyone gets it. Few large transactions write far less to the disk than one for each request.
  `seq` comes from the log, so it goes on after a restart, and after a start `GET /v2/alerts` and the stream begin
  with the newest alerts of the log (up to `ALERT_BUFFER`). `match_id` is unique in the log: an alert whose
  `match_id` is there already is not given out again (counted in `patternstudio_alert_repeats_dropped_total`).
  `patternstudio_alert_log_pending` shows the alerts that wait for the log and
  `patternstudio_alert_log_write_failures_total` the batches that it refused (they are tried again). The file is
  written with `synchronous=NORMAL`: a crash of the process loses no commit, but a power loss or a crash of the
  operating system can roll back the last commits, whose alerts may have been given out already. SQLite waits for
  the disk when it copies its write-ahead log into the file, which the server does every 40 MB of the log (10 000
  pages, not the default of 1000, which on an SD card costs most of the time of a busy log), and Linux writes the
  rest within about half a minute by default: that is what a power loss can take. The `-wal` file next to the
  database keeps the size that it reached, about 40 MB.
- **Open windows and sequences survive a restart.** Every `PATTERNSTUDIO_API_SNAPSHOT_INTERVAL_S` (5 s by default),
  and only when something changed, the engine state is written to the file in one transaction, after the alerts it
  already raised are in the log; a graceful stop writes it too. The start restores it after the stored rules were
  loaded: a rule that changed since (or that is gone) starts empty, the others keep their state. A window close or an
  absence that fell due while the server was down fires once, at the first tick. A graceful restart loses nothing;
  after a crash, rules, webhooks and every alert that anybody received are kept, and open windows and sequences go
  back by `SNAPSHOT_INTERVAL_S` and the batch that was running at most (measured: 4.8 s). A snapshot that cannot be read is logged and the server starts with empty state.
- **Resent events stay resent.** The events of a batch sent again with its `Idempotency-Key` count once also
  across a restart: what the server has seen is in the engine snapshot (see
  [Sending a batch again](#sending-a-batch-again-idempotency-key)).
- **Webhooks survive a restart**, and their delivery goes on from their progress: after a start each webhook first gets,
  in a thread of its own, the alerts of the log that it had not got, then the new ones; a receiver that is down holds
  back only its own webhook. An alert can reach a receiver twice (after a crash, the ones in flight), always with the
  same `Idempotency-Key`. Alerts that `ALERT_LOG_MAX` deleted from the log before a webhook got them are not sent; the
  log names the webhook and `patternstudio_webhook_lost_total` counts them (alerts of other rules count too). While the
  log cannot be read, the delivery of new alerts waits too, and `patternstudio_webhook_log_read_failures_total` counts
  the failed reads: alert on any increase. A new
  webhook gets the alerts from the moment it is made. With Kafka (`--bootstrap ... --db`) the file keeps the webhooks
  only, without alert log or progress; a later start with `--embedded` begins them at the newest alert of the log.
- **Secrets encrypted.** The URL, the headers and the signing secrets of each webhook are stored with AES-256-GCM, with
  the key in `PATTERNSTUDIO_API_SECRET_KEY_FILE`. Without it the first start makes `FILE.key` next to the database
  (32 random bytes, mode 600) and logs its path; later starts use it. Whoever has both files has the secrets: keep the
  key out of the backups of the database. The file names the id of its key, and a start with another key ends with
  code 1 and names both ids. To change the key, stop the server, run
  `python -m patternstudio.api rotate-secret-key --db FILE --new NEW.key` (it refuses, and changes nothing, while
  another program has the file open; the old key is `FILE.key`, or in
  `PATTERNSTUDIO_API_SECRET_KEY_FILE` or `PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE`), which encrypts every secret again
  in one transaction, and start the server with `PATTERNSTUDIO_API_SECRET_KEY_FILE=NEW.key`.
- **Files of 2.x.** At the first start of 3.0 a file of schema 2 (written by 2.0.0 and by 2.1) is copied byte for
  byte to `FILE.2.1-backup`, and one of schema 1 to `FILE.2.0-backup`; then the file moves to schema 3 in place. A backup
  that exists is never written over. 2.x cannot open the moved file: to go back, start 2.1 with the backup.
- **Upgrade from 2.1.** Run `upgrade-check` of 3.0 on a copy of the file first ([Rules](#rules), "Before the upgrade").
  Then stop the server of 2.1 (a clean stop) and start the one of 3.0 with the same `--db` and the same options:
  it writes `FILE.2.1-backup`, moves the file, makes `FILE.key` (unless `PATTERNSTUDIO_API_SECRET_KEY_FILE` names a
  key) and lists the rules and every version upgraded to `ir_version` 3. The tumbling and session windows of 2.1 get
  `"emit": "every_event"` and alert at every event as before; a window made in 3.0 alerts once, at its close. The
  server of 2.1 kept open windows and sequences in memory only: those open at its stop are gone, and 3.0 starts them
  afresh; from then on 3.0 keeps them over its own restarts (above). To go
  back, stop 3.0 and start 2.1 with a copy of `FILE.2.1-backup` as `--db`: changes made with 3.0 are not in it. Tested
  by `tests/integration/test_upgrade_from_2_1.py` (`test_one_server_from_2_1_0`): the wheel of 2.1.0 makes rules, a
  session window and versions, 3.0 then serves the same file (the backup is the file of 2.1 byte for byte, the rules
  and versions are those of 2.1 upgraded, the window gives the alerts of 2.1, a session open at the stop of 2.1 is
  gone), 2.1 refuses the moved file and serves the backup as it was.

### Several instances

With `--config-topic TOPIC` rules, their versions, streams and webhooks are in a Kafka topic instead of a
database, and any number of API processes can serve them. Each one takes changes, and the others have them
a moment later. A change writes the config topic and the rules topic in one transaction, so a stored rule is
always deployed: `deploy_status` is always `deployed`, and 502 `deploy_failed` does not occur.

```
kafka-topics.sh --create --topic patternstudio.config --partitions 1 --replication-factor 3 \
    --config cleanup.policy=compact --config min.insync.replicas=2 --bootstrap-server ...
kafka-topics.sh --create --topic patternstudio.webhooks --partitions 12 --replication-factor 3 \
    --config cleanup.policy=compact --config min.insync.replicas=2 --bootstrap-server ...
python -m patternstudio.api serve --bootstrap k1:9092,k2:9092,k3:9092 --config-topic patternstudio.config
```

- The topic must have **one partition** and be compacted. The rules topic must have one partition too.
  `--config-topic` needs `--bootstrap`, and excludes `--db` and `PATTERNSTUDIO_API_DB` (exit code 2).
- **Secrets at rest.** `--config-topic` needs `PATTERNSTUDIO_API_SECRET_KEY_FILE` (exit code 2 without it): a file
  with 32 random bytes, or one line of their base64, the same file on every instance, mode 600
  (`(umask 077; head -c 32 /dev/urandom > secret.key)`). The URL, headers and signing secrets of each webhook are stored
  encrypted with it (AES-256-GCM). The config topic names the id of its key (the first 8 bytes of its SHA-256, in
  hex): an instance with another key ends with code 1, its log names both ids, and it writes nothing. The first
  instance of 3.0 moves a topic of 2.1 to the new format in one transaction; instances of 2.1 do not read the topic
  after that. `python -m patternstudio.api rotate-secret-key --bootstrap ... --config-topic TOPIC --new FILE`
  encrypts every secret again with a new key, in one transaction. During a rotation the instances run with the
  new key in `PATTERNSTUDIO_API_SECRET_KEY_FILE` and the old one in `PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE`
  (or `serve --previous-secret-key-file FILE`). The steps, the old plain values of 2.1 and the loss of the key:
  [Secret key](high-availability.md#secret-key). Without `--config-topic` they seal the webhooks of the database:
  see [One server](#one-server).
- **Signed rules.** With `PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE` (an Ed25519 private key in PEM, mode 600, the same
  file on every instance) the API signs every record that it writes into the rules topic, with or without
  `--config-topic`; workers with `--rules-public-key` run only those. At the start an instance writes again, signed and
  as `ir_version` 3, every rule whose record in the rules topic is not signed with its key but with the key before it,
  `PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE` (a public key in PEM, for a new pair). A rule that only the config
  topic vouches for is never signed (the log names it in an error), with one exception that you ask for:
  `PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once` (the only value; step 3 of the upgrade from 2.1) signs every rule and
  route of the config topic once if no record of the rules topic and no route carries a signature at all, and else
  ends the start with code 2. Remove it after that start. Without a key file the records are not signed and the log
  says so at the start. The key pair, the rotation and what the workers do:
  [Signed rules](high-availability.md#signed-rules).
- **All instances need the same settings**: event key fields, events topic, whether it is shared, rules topic and default stream. The first one
  writes them into the topic, and they cannot be changed afterwards, with [one exception](#from-one-stream-to-a-shared-topic). One with other settings ends with code 1, and
  its log names the setting and both values. So does one whose config topic holds something else. The tokens should be the same as well; nothing checks that.
- **At the start** an instance reads both topics and does not publish every rule again. It writes only those
  whose record in the rules topic is missing or is not the one that the config topic names, and logs their ids.
  If a topic cannot be read or written, it ends with code 1 after one to a few minutes; the log names a missing
  permission with topic, operation and user. [Permissions](runtime.md#permissions) lists what the user needs.
- **Only the API may write the rules topic.** A record that comes from elsewhere, for example from an API of
  2.0 that still runs, is used by the workers. The API logs it and counts it in
  `patternstudio_config_foreign_rule_records_total`. The next start of an instance replaces it, and so does a
  change of that rule.
- **A config topic without any rule next to a rules topic with rules refuses the start**: the instance would take
  these rules away from the workers. This is so if the config topic was deleted, or if the rules belong to an API
  with a database. To bring the rules of a database over, start with `--import-db FILE`
  ([Rules from a database of 2.0](high-availability.md#rules-from-a-database-of-20)). To start without these rules, use a new
  config topic and a new rules topic, or write a tombstone for each rule into the rules topic.
- **A rule whose config record cannot be read** is left alone: the start does not compare what the rules topic has
  for it, and the log names it.
- **If the config topic is deleted or made again while instances run**, they refuse every change (503
  `backend_unavailable`), go on answering reads and taking events, and never fill the new topic. The same holds
  when a newer release has written a format that this one does not know. Stop all of them before you start one
  with a new topic.
- **If the rules topic is deleted, or deleted and made again, while instances run**, they refuse every change (503
  `backend_unavailable`, then `not_ready`), are not ready within seconds (`/v2/ready` 503), and go on answering reads.
  Before each change an instance asks a broker for the id of the rules topic: a topic that was made again has
  another one, and no rule is written into it, as it does not hold the rules that the config topic names. The log
  says what to do: if the topic is missing, create it again; a rules topic that was made again needs a restart of
  all the API instances, which write the missing rules into it at their start. A topic that is made again in the
  few milliseconds between that question and the commit of a change is not noticed by that change; the restart
  repairs it too. Reads go on only for clients that reach the instances directly: a load balancer that checks
  `/v2/ready` decides where reads go, and it finds all instances not ready at once, since they share the topic.
- **A change can answer 503 `outcome_unknown`**: Kafka did not confirm it in time, and it may have been made or
  not. This can also happen without a fault, when several instances make changes at the same time. Read the
  object before you repeat the request. After `rules_busy` and `backend_unavailable` nothing was changed.
- **Alerts can be followed on any instance**, see [Following alerts on any instance](#following-alerts-on-any-instance).
- **Per instance** are the limits of the assistant and of dry-runs, connections and metrics.
- **Each webhook is delivered by one instance**, see [Webhooks of several instances](#webhooks-of-several-instances). That needs
  the second topic, `--webhooks-topic` (`patternstudio.webhooks` by default). Without it everything else works, and the log says that no webhook
  is delivered.

#### From one stream to a shared topic

A deployment with a config topic can change from `--events-topic T=S` to `--shared-events-topic T=S`, with the same topic
and default stream and nothing else different. This works in one direction only.

1. Restart every worker with `--shared-events T=S`, one by one. The API does not check this.
2. Restart the API instances with `--shared-events-topic T=S`, one by one. The first one writes the change into the
   config topic and logs a warning. If several start at the same time, one writes it and the others find it done.
3. Only when all instances have the option, send events of other streams and create rules that join streams.
4. If the workers need `--stream-field`, add it only now, when they have also read all events that were stored before step 2 was
   complete. An instance without the option writes events without the header, and with `--stream-field` a field of the
   event would then decide its stream, instead of `S`.

With a database (`--db`) the same order holds, for its one API process. There nothing guards the way back: an API that is started
again with `--events-topic` is not refused, although it does not name streams and marks the rules that join them as `failed`.

Between the first and the last restart, an instance without the option goes on. It takes events of stream `S`, which
count for the same stream (without `--stream-field`) and have the same keys, and rejects those of other streams: they are not in `failed`, so a client
that sends them too early loses them. For a rule that joins streams it answers 409 `streams_not_joinable`, but
it lists, disables and deletes those that others created. It logs once that it must be restarted with the option. Without it,
**it does not start again** (exit code 1), also after a crash; nor does any other instance without it.

## Authentication

Every request needs `Authorization: Bearer <secret>`. Tokens come from `PATTERNSTUDIO_API_TOKENS`
(comma separated) and from `PATTERNSTUDIO_API_TOKENS_FILE` (one per line; blank lines and lines that
start with `#` are left out). Their secrets are compared as SHA-256 digests in constant time.

A token is written `name:scope+scope:secret`. The secret is everything after the second `:`, so it may
hold `:`; in the variable it cannot hold `,`. The header carries the secret only:

```
export PATTERNSTUDIO_API_TOKENS="console:read+write:$(openssl rand -hex 24),feed:ingest:$(openssl rand -hex 24)"
curl -H "Authorization: Bearer <the secret of feed>" ...
```

| Scope | Allows |
|---|---|
| `read` | `GET` of rules, versions, streams, webhooks (without secrets), templates, alerts and the alert stream; validate, explain, dry-run |
| `ingest` | `POST /v2/events` and `POST /v2/events/{stream}` |
| `write` | changes of rules, streams and webhooks; `POST /v2/ai-generate` (it costs money) |
| `metrics` | `GET /v2/metrics` |
| `admin` | all of the above, and routes for administration (today only `POST /v2/webhooks/{id}/secret` needs it) |

- A request whose token lacks the scope of the route gets 403 `forbidden`, with the scope in the
  message and in `details.scope`. The scope is checked before the body is read. The OpenAPI document
  names the scope of each route in `x-patternstudio-scope`.
- `GET /v2/whoami` answers `{"name": ..., "scopes": [...]}` for any valid token, whatever its scopes.
  The SDK has `Client.whoami()`. The web console asks it and hides what the token cannot do: with
  `read` only, the editor shows a rule without saving it, and the Test page has no live sending without
  `ingest`.
- A token as 2.1 wrote it, without `:`, still works and has `admin`. At start the log says once how
  many such tokens there are. Its name (in `whoami`) is the first 8 hex digits of its SHA-256 digest;
  a named token may not take that name.
- **A 2.1 token that holds `:` changes its meaning.** It is now read as `name:scope+scope:secret`. If the
  part between the first two `:` is not a list of scopes, the start fails. If it is one (`x:admin:rest`,
  `x:read+write:rest`), the token silently becomes a token named `x` with those scopes, whose secret is
  only `rest`: clients that send the whole old token get 401. The start log warns once when named tokens
  have a secret shorter than 16 characters. Before the upgrade, give such tokens a name and scopes.
- Errors in the tokens stop the start (exit code 2). They name the variable or the file and the place of
  the item, never its secret. They may repeat a name or an unknown scope that is written in plain
  lowercase letters, as given. Two tokens with one name or one secret are refused.
- On Linux and macOS a token file that the group or others can read gives a warning with its path:
  `chmod 600` it.

- With no tokens configured, everything but health answers 401. The API is never open by accident:
  only `PATTERNSTUDIO_API_AUTH_DISABLED=true` opens it. With that setting the API starts only on a
  loopback `--host` (exit code 2 otherwise, also with TLS).
- The files of the web console (`GET` and `HEAD` under `/ui/`, and `/`, which leads there) are public.
  They hold no data: every call the console makes to `/v2` needs a token.
  `PATTERNSTUDIO_API_CONSOLE=false` turns the console off. The console is not supported under a root path
  (the `root_path` of an ASGI server, or a proxy that adds a prefix): with a root path its files answer 401.
- Unknown paths also answer 401 without a token. Tokens in the query string are ignored.
- Scopes are per route. There are no per-rule permissions, users or tenants.
- Use long random tokens. The SDK replaces the token by `***` in errors, so a short one that is part of
  an error code would alter `code`.
- To change tokens, change the variable or the file and restart.
- On a loopback address the API speaks plain HTTP. On any other one it serves HTTPS, unless
  `--insecure-http` says that a reverse proxy in front of it ends TLS ([HTTPS](#https)).
- **Do not expose the server directly to the internet**, also because of connections: they count
  towards `MAX_CONNECTIONS` before any token is checked. Those that are silent, slow to send or do not
  read the answers are closed after the times under [Limits](#limits). But a client that keeps opening
  new ones, or keeps just enough data moving on many, can still keep others out (503, health
  included). A reverse proxy with its own timeouts
  and a limit per client address prevents that.

The open routes of the API are `GET /v2/health` and `GET`, `HEAD` and `OPTIONS /v2/ready`.
**`HEAD /v2/health` answers 401** (405 with a token), so configure load balancer probes of health to use
GET. The open routes are matched on the path the server receives: a proxy that adds a prefix
(`/ps/v2/health`) must strip it, otherwise they answer 401 too.

CORS is off until `PATTERNSTUDIO_API_CORS` lists the exact origins. Credentials (cookies) are never
allowed. A page may send `Authorization`, `Content-Type`, `Last-Event-ID`, `Idempotency-Key`,
`Accept-Language` and `PatternStudio-Config-Position`. A 413 for an oversize body has no CORS headers, so a
browser reports it as a CORS failure.

## Limits

`GET /v2/health` reports the first four, as enforced, so that clients can split batches.

| Limit | Default | Variable (`PATTERNSTUDIO_API_...`) | When exceeded |
|---|---|---|---|
| Events per batch | 1 000 | `MAX_INGEST_BATCH` | 413 `batch_too_large` |
| Request body | 1 048 576 bytes | `MAX_BODY_BYTES` | 413 `payload_too_large` |
| One event, as JSON | 65 536 bytes | `MAX_EVENT_BYTES` | event rejected by index |
| Events per dry-run | 10 000 | `MAX_DRYRUN_EVENTS` | 413 `too_many_events` |
| Text value or key in an event | 256 characters | `MAX_EVENT_STRING_LEN` | event rejected by index |
| Nesting of an event | 64 levels | fixed | event rejected by index |
| Rule JSON | 262 144 bytes | `MAX_RULE_BYTES` | 413 `rule_too_large` |
| One record in Kafka (`--config-topic`) | the limit of the topic, 1 MiB by default | `max.message.bytes` of the topic | 413 `rule_too_large`; for a stream or webhook 413 `payload_too_large`. Nothing was changed |
| Stored rules | 1 000 | `MAX_RULES` | 409 `rule_limit` |
| Routed topics in Kafka (`--config-topic`) | 20 | `MAX_ROUTED_TOPICS` | 409 `route_limit`, nothing was changed |
| Versions kept per rule | 100, the current one included | `MAX_RULE_VERSIONS` | the oldest are deleted |
| Time for one batch (embedded) | 5 s | `INGEST_BATCH_BUDGET_S` | the rest is rejected by index |
| Time for the broker to confirm the events of a request (Kafka) | 10 s, at most 120 s | `INGEST_TIMEOUT_S` | the events not confirmed are rejected by index; 503 `backend_unavailable` if none was confirmed |
| Ingestion requests at once | 128, half of `MAX_CONNECTIONS` | `MAX_CONNECTIONS` | 503 `ingest_busy`, nothing was stored |
| Bytes of the ingestion requests at once (their `Content-Length`, or `MAX_BODY_BYTES` without one, held from before the body arrives: a slow upload holds its share for up to `REQUEST_BODY_TIMEOUT_S`) | 64 MiB, at least `MAX_BODY_BYTES` | `MAX_INGEST_BYTES` | 503 `ingest_busy` with `Retry-After: 1` before the body is read, nothing was stored |
| Wait for another rule change | 5 s | `RULE_LOCK_TIMEOUT_S` | 503 `rules_busy`, nothing was changed |
| Dry-run time | 10 s | `DRYRUN_TIMEOUT_S` | 422 `dryrun_timeout` |
| Dry-runs at once | 2 | `DRYRUN_MAX_CONCURRENT` | 429 `busy` |
| Dry-run result | 10 000 matches, 2 MiB | fixed | truncated, flagged in `stats` |
| Alerts in memory | 10 000 and 64 MiB of JSON | `ALERT_BUFFER`, `ALERT_BUFFER_BYTES` | the oldest are forgotten |
| Alerts in the alert log of one server (`--embedded --db`) | 10 000 | `ALERT_LOG_MAX` | the oldest are deleted |
| Engine snapshot of one server (`--embedded --db`) | every 5 s, when the state changed | `SNAPSHOT_INTERVAL_S` | a crash loses the open state of that long |
| Window for repeated alerts (Kafka mode) | 900 s, greater than 0 | `ALERT_DEDUP_WINDOW_S` | a copy of an alert whose `ts_ms` is further apart is not a repeat |
| Alert stream clients | 99 | fixed | 503 `too_many_subscribers` |
| Webhooks | 20 | fixed | 409 `webhook_limit` |
| Registered streams | 200, of 500 fields | fixed | 409 `stream_limit`, 422 |
| Connections at once (`serve`) | 256 | `MAX_CONNECTIONS` | 503 from the server, not in the API's error format |
| Time to send the head of a request (`serve`) | 10 s | `REQUEST_HEAD_TIMEOUT_S` | connection closed |
| Time for the TLS handshake (`serve --tls-cert`); these connections do not count in `MAX_CONNECTIONS` | the same | `REQUEST_HEAD_TIMEOUT_S` | connection closed |
| Time to send the body of a request (`serve`) | 30 s | `REQUEST_BODY_TIMEOUT_S` | connection closed |
| Time without reading, once the send buffer (64 KiB) is full or the connection is being closed (`serve`) | 30 s | `RESPONSE_READ_TIMEOUT_S` | connection closed |
| Idle time between two requests (`serve`) | 5 s | `KEEP_ALIVE_S` (whole seconds) | connection closed |

The limit on text length applies to **every** text value of an event, not only to those a regex
reads. Long free text needs a higher `MAX_EVENT_STRING_LEN`: the time of a regex search grows with the
length of the text, see [Regular expressions](#regular-expressions).

Two more limits are in the engine. The quantifiers of a sequence may add up to at most 1000 events
(`max`, or `min` for a step without `max`); a rule that asks for more is refused. And each rule states
its **run bound**: a repeating step without a maximum (`"max": null`) has `max_run_events` in its
quantifier, 1000 when the rule leaves it out (2.1: 200 for every rule), at least its `min`. An open
sequence keeps at most that many events of the step. If it needs one more it is dropped and its match
is lost, but not in silence: that is an **overflow**. The rule's `GET /v2/rules/{id}` shows
`"overflow": {"count": 3, "last_ms": 1767225600000}` (`{"count": 0, "last_ms": null}` before the first),
the console shows it on the rule's page, `patternstudio_run_overflow_total{rule="..."}` counts it, and
the log names the rule. One server writes each overflow to its alert log, in a table apart from the
alerts (never shown as an alert, and no alert `seq` is taken), so the count survives a restart (with `--db`); with Kafka the workers write
it to their dead-letter topic, and the API counts the overflows there when it is started with the same
`--dead-letter-topic`. An event that makes several open sequences of one key overflow is one overflow.

A rule may state at most `MAX_RUN_EVENTS_CAP` (10 000) events; above it the rule is refused with 422
`max_run_events_above_cap`, whose message names the cap. `POST /v2/rules/validate` answers
`memory_estimate_bytes`, an estimate of one open sequence per key at its bounds (events of 1 KB), and
the explanation states the bound. A worker clamps a larger bound to its `--max-run-events-cap` (10 000)
and logs it once per rule. Large bounds are expensive for rules with `skip: "no_skip"`: see "Sequence
bounds" in [runtime.md](runtime.md#failure-handling). Rules in which every step has a `max` never
overflow. `PATTERNSTUDIO_API_MAX_RUN_EVENTS` of 2.1 is gone: a server that finds it refuses to start.

Other variables: `DB`, `CONSOLE` (`true`), `STATE_TTL_MS`, `MAX_STATE_BYTES` (one server, or `serve --max-state-bytes`: the
most bytes of engine state, 60 % of the memory limit of the container by default; past it the keys updated longest ago are shed and
counted in `patternstudio_state_keys_shed_total{rule}`, see
[The memory limit of the state](runtime.md#the-memory-limit-of-the-state)), `MAX_FUTURE_SKEW_MS` (3 600 000), `EVENT_KEY_FIELDS`,
`EVENT_TIME`, `MAX_OUT_OF_ORDERNESS_MS`, `IDLE_TIMEOUT_MS` and `LATENESS_MS` (see
[Event time on one server](#event-time-on-one-server)),
`SSE_HEARTBEAT_S` (15), `SSE_SEND_TIMEOUT_S` (10), `ALLOW_PRIVATE_WEBHOOKS`,
`WEBHOOK_USE_ENV_PROXY`, `WEBHOOK_ALLOW_HTTP`, `SECRET_KEY_FILE` and `PREVIOUS_SECRET_KEY_FILE` (see
"Secrets at rest" below), `RULES_SIGNING_KEY_FILE` (see "Signed rules" below) and the `AI_*` ones below. A malformed value, or a limit below 1, stops `serve` with
exit code 2.

## Errors

Every error of the API has the same body:

```json
{"error": {"code": "rule_not_found", "message": "rule not found", "details": null}}
```

Program against `code`; messages may change. They are in English, or in Spanish if the request has the header
`Accept-Language: es` (the console sends it). That also covers the `errors` and `warnings` of a validation, the
`reason` of a rejected event, the `invalid` of a stored rule and the `errors` of the assistant. A message
without a translation stays in English, and so do the logs and `deploy_error`. A browser sends the header by
itself.

| Status | Codes |
|---|---|
| 400 | `bad_request` (the body cannot be parsed: extreme nesting, integers of thousands of digits, not UTF-8) |
| 401 | `unauthorized` |
| 404 | `rule_not_found`, `version_not_found`, `stream_not_found`, `webhook_not_found`, `not_found` (no such path) |
| 405 | `method_not_allowed` |
| 409 | `rule_exists` (id **or** name taken), `version_conflict`, `rule_limit`, `route_limit`, `stored_rule_invalid`, `partition_key_mismatch`, `streams_not_joinable`, `stream_name_invalid`, `stream_limit`, `webhook_limit` |
| 413 | `payload_too_large`, `rule_too_large`, `batch_too_large`, `too_many_events` |
| 422 | `validation_error` (malformed JSON, wrong body or parameter), `invalid_idempotency_key` (see [Sending a batch again](#sending-a-batch-again-idempotency-key)), `invalid_rule`, `invalid_literal`, `regex_unsupported` (see [Regular expressions](#regular-expressions)), `unknown_rule_format`, `id_mismatch`, `invalid_webhook`, `webhook_http_refused`, `dryrun_timeout` |
| 429 | `rate_limited`, `busy`; both with `Retry-After` |
| 500 | `internal_error`, `store_corrupt` (a stored rule cannot be read) |
| 502 | `deploy_failed`, `dryrun_failed`, `ai_provider_error` |
| 503 | `backend_unavailable`, `ingest_busy` (with `Retry-After`), `alerts_unavailable` (no permission in Kafka to read them), `rules_busy`, `outcome_unknown` (the change may have been made or not, see [Several instances](#several-instances)), `route_topic_missing` (see [Routes](#routes-rules-over-several-topics-and-any-key)), `ai_not_configured`, `too_many_subscribers`, `shutting_down` |

For `invalid_rule`, `invalid_literal` and `regex_unsupported`, `details` is a list of `{"path", "message"}` with at
most 20 entries; `path` names the place in the rule, such as `pattern.where.value`. A `validation_error` about the body or a parameter lists at most 20 `{"loc", "msg", "type"}`.

## Rules

A rule is a document of format 3 (`"ir_version": 3`). The API, the SDK, the console, the assistant, the templates
and `export-db` write only format 3. A body of format 2, as 2.x wrote it, is taken too, by create, replace,
validate, dry-run and explain: it is upgraded to 3 (`patternstudio.ir.upgrade`), the answer holds the rule of
format 3 and `"upgraded_from": 2`, so scripts written for 2.x keep working. An answer to a body of format 3 has no
`upgraded_from`. The upgrade gives every window `"emit": "every_event"`, the alerts of 2.x, and drops the empty
`output`. Any other body, a rule of 1.x (`window_type`, `logic`,
`conditions`) included, gets 422 `unknown_rule_format` with the message
`unknown rule format: a rule needs ir_version: 3`; `POST /v2/rules/validate` gives the same message in `errors`, and
so does the assistant for a reply in another format. `serve --import-db` does not import a row in another format and
names it in its report with `unknown_rule_format`. `POST /v2/rules` creates, `PUT /v2/rules/{id}` replaces an
existing rule and does not create one.
An `id` has 1 to 128 characters of `A-Za-z0-9_.:-`. `.` and `..` are refused, because browsers resolve them in a
URL.

**`kind` is required** on every pattern node and every predicate:

```json
{"ir_version": 3, "id": "hot", "name": "Hot sensor", "partition_by": ["sensor_id"],
 "pattern": {"kind": "event",
             "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}
```

A rule of format 3 has no field `output`: a rule that has one is refused. `>`, `>=`, `<`, `<=` and `between` need
numbers (a boolean is no number): any other value gets 422 `invalid_literal`, with the place in `details`.

**Rules stored by 2.x** (in the SQLite file, the config topic or the rules topic) are read and upgraded each time,
never rewritten. A stored rule that format 3 refuses, such as `"op": ">", "value": "75"`, which never matched in
2.x, is listed with `invalid` saying why, is not deployed, and reading it alone answers 409 `stored_rule_invalid`:
replace or delete it. The other rules start as before. `export-db` writes the rules and versions in format 3;
one that this release refuses is copied as it is stored and named in the log.

**Before the upgrade: `upgrade-check`.** With 2.x still running, run the command of 3.0 on a copy of the SQLite
file, on what `export-db` wrote, or on the records of the config topic (one JSON object `{"key": ..., "value": ...}`
per line, or `KEY<TAB>VALUE` lines as `kafka-console-consumer.sh --property print.key=true` prints them), with the
`PATTERNSTUDIO_API_*` variables that the API of 3.0 will get:

```bash
python -m patternstudio.api upgrade-check rules.db           # a list for people, with the fix of each section
python -m patternstudio.api upgrade-check rules.db --json    # the same as one JSON object
```

It never changes the file (SQLite opens it as one that never changes; a file with changes in its `-wal` is read
from a copy). It lists, rule by rule (the newest version of each) and with the fix of each section:

| Section | What 3.0 does otherwise |
|---|---|
| `broken` | Rules that format 3 refuses, with the reason: `invalid_literal` (numbers for `>` `>=` `<` `<=` `between`, a text for `contains` `starts_with` `ends_with` `regex`, a list for `in`, a window compared with one of those or `==` `!=`) or `regex_unsupported` (RE2 refuses the pattern). They stay as broken versions, not deployed. Some matched in 2.1 only because 2.1 converted values (`contains 7`, `regex 5.0`, `in 3`, a window `== "3"`) |
| `numeric_comparisons` | Fields compared with numbers or booleans: `"75"` is no longer 75, and `true` is not 1 |
| `regex_meaning` | Patterns with `\d` `\w` `\s` `\b` (ASCII only on RE2), POSIX classes such as `[[:alpha:]]`, or `$` without `(?m)` |
| `windows_every_event` | Tumbling and session windows: they keep alerting at every event as in 2.1; new ones alert at close |
| `run_bound_default` | Repeating steps without `max`: a run holds up to 1 000 events, 200 in 2.1 |
| `bare_tokens` | Tokens without a name and scopes (they get `admin`), tokens of 2.1 with `:` that 3.0 refuses or reads as `name:scopes:secret`, and `refused_together`: two tokens with one name or one secret, with which 3.0 does not start; each named by its place, never by a piece of it |
| `http_webhooks` | Webhooks with `http://` beyond loopback, by host (only the records of a config topic hold the webhooks of 2.1) |
| `settings_gone` | Variables that 3.0 no longer reads, such as `PATTERNSTUDIO_API_V1_KEY_FIELD`, or with which it does not start: `PATTERNSTUDIO_API_MAX_RUN_EVENTS` (each rule states `max_run_events`; `PATTERNSTUDIO_API_MAX_RUN_EVENTS_CAP` is the most that one may state) |

Exit code 0 when every section is empty, 1 when one lists something, 2 when the file cannot be read.

**Two people, one rule.** A `PUT` wins over a change that somebody else made in the meantime. To avoid that,
send back what you read of the stored rule, as `?expected_version=3&expected_updated_at_ms=1766660000000`: if it
has changed, the answer is 409 `version_conflict`, with the current `version` and `updated_at_ms` in
`details`, and nothing is stored. Either parameter works alone, but switching a rule on or off changes only
`updated_at_ms`, and a rule that was deleted and created again starts at version 1. If the stored rule is already
equal to the new one there is no conflict, so a request whose answer was lost can be repeated.

A replacement or restore adds a version if it changes the stored rule. If nothing changes, the rule is only
deployed again: `version` and `updated_at_ms` stay the same, and its open windows, sequences and cooldowns go
on. Any change, also of the name, starts them again. Only the newest 100 versions are kept
(`MAX_RULE_VERSIONS`). `GET /v2/rules/{id}/versions` returns them newest first in
pages of `limit` (20 by default, at most 100); pass `next_before` as `before` for the next page. Restoring
a version brings back its body but keeps the current enabled or disabled state.

`POST /v2/rules/validate` answers 200 also for an invalid rule: look at `valid` and `errors`. Its
`warnings` cover fields that a registered stream does not declare and problems of this deployment.
Registered streams (`/v2/streams`) only produce these warnings, and one for events of
[a stream that is not registered](#events): the fields of events are not checked against them.

**After an upgrade** a stored rule may break a check that is new. Such a rule does not run: startup logs
the reason and marks it `failed`. The lists of rules and of versions still show it, with the reason in `invalid`
(`null` for every other rule), so that you can correct it: `PUT` a new body, restore an older version that
is valid, or `DELETE` it. Other requests for that rule answer 409 `stored_rule_invalid`, and so does
restoring a version that is itself invalid. If the stored text is damaged, the lists show only
the `id`, and the other requests answer 500 `store_corrupt`.

### What `deploy_status` means

It compares the runtime with the **stored** rule.

- `pending`: stored, no outcome recorded yet.
- `deployed`: the runtime confirmed the stored state. In embedded mode the engine has the rule. In
  Kafka mode **the broker** has it, not yet the workers: they apply it a moment later, or seconds later while
  Kafka has a fault, and if a worker rejects the rule the API does not know. The metrics of the workers tell both: see
  [Rule hot deploy](runtime.md#rule-hot-deploy-compacted-rules-topic).
- `failed`: the runtime did not confirm the stored state. It does **not** mean that nothing runs.

| What failed (502 `deploy_failed`) | What usually runs |
|---|---|
| create | nothing |
| replace, restore | the **previous version** |
| disable | the rule, which keeps firing |
| delete | the rule, although the API no longer lists it |

The rule is saved in spite of the 502, so repeat a failed create as a `PUT`: another `POST` answers
409. Every restart deploys the enabled rules again. A failed delete stays recorded as pending: the
same `DELETE` tries again, and so does every startup. After a timeout in Kafka mode the broker may
still have taken the change.

Rule changes run one at a time. While the broker does not answer, one change can take 10 s. Another
one that has waited 5 s for its turn gets 503 `rules_busy` with `Retry-After` and changes nothing.

If the broker is down when the API starts, the rules are marked `failed` and stay so until they are
written again or the API restarts.

## Events

`POST /v2/events` takes `{"stream": "default", "events": [...]}`, and `POST /v2/events/{stream}` one
event as the body. Both answer 202 with
`{"accepted": n, "rejected": [{"index", "reason"}], "failed": [index], "warnings": [text]}`. **A 202 can contain
rejections**; always check them. A 202 says that the events were taken, not that their alerts are in the alert log:
in Kafka mode a worker makes them later, and a `GET /v2/alerts` right after the 202 may not list them yet.

- An event's time is its `timestamp` field in epoch milliseconds, else the server's clock. Rules in
  processing time (the default) that keep state (sequences, windows, `all_of`/`any_of`, cooldowns)
  ignore it and use the clock when the event is processed (in Kafka mode, the time at which Kafka stored the
  event, or the worker's clock if [the topic](runtime.md#the-time-setting-of-the-events-topic) does not have it). So old
  events sent now count as happening now, and the events of one batch as a burst: the `rate` of a
  client that sends its readings in batches is far too high.
  Use a dry-run to test such a rule on past events, or event time: on one server with `--event-time`
  ([Event time on one server](#event-time-on-one-server)) or on a worker with `--event-time`.
- An event more than one hour ahead of the clock is rejected (`MAX_FUTURE_SKEW_MS`). In Kafka mode the
  worker decides (`--max-future-skew-ms`), after the API has answered 202, and compares with
  [the time at which Kafka stored the event](runtime.md#the-time-setting-of-the-events-topic).
- `ingest time budget exceeded` (embedded) means the batch took too long and this event was not
  processed. It is safe to send those events again, in the same order; `failed` lists them.
- In Kafka mode `not confirmed by the broker in time`, `not delivered to the broker` and a 503
  `backend_unavailable` are ambiguous: the event may be stored, and sending it again without an
  `Idempotency-Key` can duplicate it (see [Sending a batch again](#sending-a-batch-again-idempotency-key)).
- **Without an `Idempotency-Key`, send only the events in `failed` again.** They were valid, but the broker did not confirm them or, in
  embedded mode, there was no time to process them. Every other rejected event was invalid or is too
  large for the broker: do not send it again, it would be rejected again. If no event was confirmed the
  answer is 503 `backend_unavailable` with the list in `error.details.failed`; there too, an event of the
  request that is not in the list must not be sent again. The 503 gives no reasons for these.
- `warnings` is empty, except with `--shared-events-topic`: if any stream is registered and that of the request is
  not, it has one text that says so, as the name may be misspelled. The events are stored all the same.
- **While a partition has no leader** the events of the other partitions are still stored. A request
  with events for that partition waits up to `INGEST_TIMEOUT_S`. After that, events for it are refused at
  once for 5 s (`its partition did not answer a moment ago`; these were not sent). Then one request tries
  it while the others are still refused; each time that fails the pause gets longer, up to 20 s. Until the
  API has learnt from the broker how many partitions the topic has, the 5 s apply to the whole topic.
- A partition is **late** when an event has waited for 2 s and the partition has confirmed nothing in the
  last 2 s; one that is slow but goes on confirming is not. At most a quarter of `MAX_CONNECTIONS` (64)
  requests wait for late partitions, all of them together. Events of further requests for these partitions
  are refused at once with the same reason. If more requests than that were waiting already, the newest get
  `not confirmed by the broker in time`. Until a partition is late its requests are not limited: if more
  than 128 of them wait, the next requests get `ingest_busy`, whatever their partition. With `INGEST_TIMEOUT_S` of 2 s
  or less no partition is ever late, so this limit never applies.
- **A healthy broker that pauses for more than 2 s** looks the same. If more than 64 requests wait for it
  at that moment, those that give up may have their events stored when it goes on, so sending `failed`
  again stores them twice. With 64 waiting requests or fewer none gives up before `INGEST_TIMEOUT_S`.
- **The timeout of a client must be longer than `INGEST_TIMEOUT_S`.** Otherwise it gives up before the
  answer comes and does not learn which events were stored. That of the Python SDK is 15 s, longer than
  the default of the server: with a higher `INGEST_TIMEOUT_S` use `Client(url, token, timeout_s=...)` above it
  (`timeout_s=40` for the 30 s of `docker-compose.ha.yml`).
- Requests that wait for the broker take up connections, so at most half of `MAX_CONNECTIONS` may do so.
  The next one gets 503 `ingest_busy` at once, with `Retry-After: 1`, and nothing of it was stored. This
  holds for the embedded mode too.
- **Their bodies have a limit too**: `MAX_INGEST_BYTES` (64 MiB) for all ingestion requests together, counted by their
  `Content-Length` from before the body is read until the answer is sent. A request that does not fit gets the same 503
  `ingest_busy` at once. So a client that sends its body slowly holds its share all that time, up to
  `REQUEST_BODY_TIMEOUT_S` (30 s): 32 clients that announce 1 MiB and send it slowly fill the 32 MiB of
  `docker-compose.ha.yml` for everyone else. Load balancers that limit the connections of one address bound this. Each byte of a body takes several bytes of memory while it waits: parsed and queued for the
  broker, a body of 1 MiB took 3.4 MiB (events with text) to 6.2 MiB (arrays of numbers) in a test with 100 such
  requests at once, of which 64 were let in. The queue of the producer holds at most twice `MAX_INGEST_BYTES`
  (`queue.buffering.max.kbytes`, which `--kafka-config-file` can change). Lower `MAX_INGEST_BYTES` where an API has
  little memory: `docker-compose.ha.yml` sets 32 MiB for its 640 MiB.

### Sending a batch again: `Idempotency-Key`

Events are delivered **at least once**: after a timeout or an ambiguous answer a client does not know what was stored.
The header `Idempotency-Key` makes a resend safe:

- The key has 1 to 128 characters of `A-Z a-z 0-9 _ . : -`; anything else (an empty header too) is 422
  `invalid_idempotency_key`, and nothing is stored. Use a new key for each batch, such as a UUID; the answer echoes it
  in `idempotency_key`, which is absent without a key. `POST /v2/events/{stream}` takes it too, for its one event.
- **The keys of all tokens are one set.** A client that sends a key that another client used within the window
  makes the events of the other at the same indexes count as repeats, and they are dropped. So keys must be random
  (a UUID, as the Python client sends), never a counter or a name that two clients could both choose.
- Each event gets the id `<key>/<index>`, its index in the request (also when events before it were rejected).
  **Send the whole batch again, the same events in the same order, with the same key**, not only `failed`: an event
  whose id was stored counts once, and the others are stored now. A batch stored in part (a timeout after its first
  events, `ingest time budget exceeded`) gets its missing events that way.
- **Window.** An id counts once while its key was last sent at most 10 minutes before (by the clock of one server; for
  the workers of 3.0 by the time of the record in Kafka: when the broker stored it, or, in a topic without append times,
  when the API sent it). A resend after that is stored again.
- **Bound.** At most 200 000 keys are kept (one server; per worker of 3.0 in Kafka mode). Past that the key sent longest ago
  is forgotten first, and a resend of it counts again: the rule is best effort then. The first such key is logged as
  a warning (`event_dedup_shedding`) and `patternstudio_event_dedup_keys_shed_total` counts them.
- **One server** drops a repeat before its engine: it is reported as accepted, raises no alert and counts in
  `patternstudio_event_repeats_dropped_total`. What it has seen is kept in its engine snapshot (with `--db`), so a
  batch sent again after a restart counts once too. After a crash it is as old as the last snapshot, at most
  `PATTERNSTUDIO_API_SNAPSHOT_INTERVAL_S`: a batch that was stored after it and is sent again after the restart
  counts twice.
- **Kafka mode.** The API stores each event with the header `patternstudio-event-id: <key>/<index>`; the API itself
  drops nothing. **Workers of 3.0** drop a record whose id they saw in the same partition within the window, before
  the engine, and keep what they saw in the partition state, so a takeover does not count a copy again
  ([Resent events](runtime.md#resent-events)). A worker of 2.x ignores the header and matches both copies. The raw
  events topic always holds both copies. A producer that writes to the topic itself may set that header to any text
  that is unique per event, with at most 128 characters before the last `/<number>` (or in all, without one): a
  longer or empty one is ignored, and that record is never dropped.
- Without a key nothing changes: no header, no dedup, and a resent event is stored again.
- The Python SDK sets a fresh key per batch and sends a batch again by itself ([Python SDK](#python-sdk)).

### Embedded mode

- By default the engine's time follows the clock. Event-time rules drop events that lag behind it by more than
  `allowed_lateness_ms`, although they are reported as accepted, and a dry-run does not show this.
  Validation warns about it. Start the server with `--event-time` for such rules (below), or use workers with
  `--event-time`.
- A sequence or `all_of` without `within_ms` waits for ever unless `STATE_TTL_MS` is set. With one partitioned by a field
  with many distinct values, memory grows. Windows, cooldowns and sequences with `within_ms` end by themselves. For event-time rules the TTL compares event timestamps with the clock, so
  leave it unset for backfills.
- A batch is not atomic: rule changes and other batches can run in between.
- Rules run in the API process, so slow rules slow the whole API. The time budget is checked between
  events, not within one: an event that many rules with large regular expressions look at can exceed it.

### Event time on one server

`serve --embedded --event-time` runs the event-time watermark of a worker with `--event-time`, with the same options
and defaults. Processing time stays the default.

| Option | Variable (`PATTERNSTUDIO_API_...`) | Default | |
|---|---|---|---|
| `--event-time` | `EVENT_TIME` | off | event time instead of processing time |
| `--max-out-of-orderness-ms` | `MAX_OUT_OF_ORDERNESS_MS` | 0 | how far the watermark trails the greatest `timestamp` seen (not the `allowed_lateness_ms` of a rule) |
| `--idle-timeout-ms` | `IDLE_TIMEOUT_MS` | none | with no event for this long, the watermark follows the clock: `now - idle - bound - 1` |
| `--lateness-ms` | `LATENESS_MS` | | deprecated name of `--max-out-of-orderness-ms` |

- The watermark is the greatest `timestamp` seen minus the bound minus 1, moved after each event, so the batches do not
  matter. An event behind it by more than a rule's `allowed_lateness_ms` is dropped for that rule: it is reported as
  accepted and counted in `late_dropped`, as a worker counts it. An absence, a `within_ms` or a window close fires when
  the watermark passes it, and never by the clock alone, unless `--idle-timeout-ms` is set.
- **Every rule runs on the timestamps of the events**, rules in processing time too (one engine has one watermark), and
  validation no longer warns about event-time rules. An event without `timestamp` gets the clock. **So do not mix
  clients that send no `timestamp` with a backfill:** each of their events moves the watermark to now, and the old
  events of the backfill that come after it are late and dropped.
- **One watermark for all keys**, as for one partition of a worker: a key whose events are far ahead makes the old
  events of the other keys late. The same events in the same order give the same alerts as a worker with
  `--event-time` (a property test compares them).
- `--idle-timeout-ms` is unsafe for backfills: once the watermark has followed the clock, the old events that come
  later are late.
- With `--db` the watermark is in the engine snapshot, so what was late before a restart stays late. A server that
  ran in processing time has the clock as its watermark: after a start with `--event-time` the older events are late.
- A bound or an idle timeout without event time, `--lateness-ms` and `--max-out-of-orderness-ms` with different values
  (or their variables), and event time with `--bootstrap` stop `serve` with exit code 2: with Kafka, start the workers
  with `--event-time`. A flag wins over its variable.

### Kafka mode: which rules can run

Workers keep separate state per Kafka partition, so all events that a rule groups together must have
the same message key. The API builds the key from `PATTERNSTUDIO_API_EVENT_KEY_FIELDS`. A rule fits
if and only if

> every event key field is in the rule's `partition_by`, **and** there is at least one key field or
> `partition_by` is empty.

| Key fields | `partition_by` | |
|---|---|---|
| `plant` | `plant`, `line` | fits |
| `plant`, `line` | `plant` | refused: one plant is spread over several partitions |
| `plant` | (empty) | refused |
| (none) | (empty) | fits: every event has the same key, so one partition and no parallelism |
| (none) | `plant` | refused |

Enabling, creating, replacing or restoring an enabled rule that does not fit answers 409
`partition_key_mismatch`. A disabled rule can be stored. The default is no key fields; the compose
file sets `sensor_id`. `GET /v2/templates` puts these fields in the `partition_by` of every template, so a template
fits as it is.

With `--events-topic` the topic is one stream and the workers match each topic separately, so a sequence, window or `all_of`
that names several streams never matches there. The same requests answer 409 `streams_not_joinable`
for such a rule (branches of an `any_of` are independent and may differ). Use a shared topic, or publish the events to one
stream and tell them apart by a field.

With `--shared-events-topic TOPIC[=DEFAULT_STREAM]` the topic holds many streams. Events of any stream are taken, and
the API names the stream of each one, also of the default one, in the Kafka header `patternstudio-stream`. A rule may
then join streams if its `partition_by` has every event key field, so all these streams need the same key fields. The
template `order_payment_join` is such a rule, with the key fields in its `partition_by`. A
rule with a stream name that no event can have (other than 1 to 64 letters without accents, digits, `_`, `.` and `-`)
answers 409 `stream_name_invalid`. **Every worker must already run 2.1 with `--shared-events` for that topic**: others take
all its events for one stream and give wrong alerts, and nothing detects it. The compose file starts both this way.
If the workers also have `--events OTHER=STREAM`, do not send events of `STREAM` through this API: unless it is the default
stream of the shared topic, they go to the dead letter. More in
[Several streams in one topic](runtime.md#several-streams-in-one-topic).

- **Changing the key fields later is not safe by itself.** At the next start the stored rules that no
  longer fit are marked `failed`, but their last published version keeps running in the workers, on
  wrongly split events, until each is fixed, disabled or deleted.
- Other producers of the events topic must use the same keys and librdkafka's CRC32 partitioner, which is not that of Java
  clients. [The key format and examples in Python and Java](runtime.md#producing-without-the-api).
- With `--events-topic` the topic carries one stream; events for another one are rejected by index.
- With a database, one API instance should own the rules topic (for more, see
  [Several instances](#several-instances)). If the rule database is lost, rules left in the topic
  keep running and the API cannot list or delete them.
- **TLS and SASL.** The options come from `PATTERNSTUDIO_KAFKA_*` variables or from a file
  (`--kafka-config-file` or `PATTERNSTUDIO_KAFKA_CONFIG_FILE`), the same ones for the API and the workers:
  see [Connecting with TLS and SASL](runtime.md#connecting-with-tls-and-sasl).

### Routes: rules over several topics and any key

With `--config-topic` the two refusals above, `partition_key_mismatch` and `streams_not_joinable`, do not
happen. Such a rule gets a **route** instead: the config topic records, in the transaction of the rule change, the source
topics and the key fields of the rule, and routers copy the events of those topics into an internal topic keyed by
the rule's `partition_by`, where workers started with `--routed-events` run it ([The router](runtime.md#the-router)); without
routers and such workers a routed rule is recorded but runs nowhere. The answer to the change says `"routed": true`; every other answer to a rule
change says `"routed": false`, also without `--config-topic`, where the refusals stay. A rule needs a route when a part
of it joins streams of several topics, or when its `partition_by` does not hold every event key field (or there are no
key fields and it is not empty). A disabled rule needs none.

- **Source topics.** The stream of `--events-topic` is in that topic, and with `--shared-events-topic` every stream
  is. Any other stream is read from the topic with its name: a rule over `orders` and `payments` reads topics
  `orders` and `payments`. There is no setting to read a stream from a topic with another name. The stream names of a routed rule must be names that a record can carry (1 to 64 letters
  without accents, digits, `_`, `.` and `-`, not `.` or `..`), else 409 `stream_name_invalid`.
- **The internal topic** is `patternstudio.routed.` followed by the `partition_by` fields joined with `.`, as in
  `patternstudio.routed.user_id`, when every field has only letters without accents, digits, `_` and `-` and the name
  has at most 80 characters. Otherwise it is `patternstudio.routed.h` and the first 12 hex digits of the SHA-256 of
  the fields as a compact JSON list (`["usuario ñ"]` gives `patternstudio.routed.h114fc99fb73e`). The rules with
  the same `partition_by` share one topic and one route, whose sources are those of all of them. The route is removed
  with the last of its rules (deleted, disabled, or changed so that it needs another route or none). When an instance
  makes the events topic a shared one, and when `--import-db` brings rules in, the routes of all rules are written
  again, in the same transaction.
- **The API makes the internal topic** before the change, if it is missing: with the partitions, the replicas and
  `min.insync.replicas` of the events topic, and `message.timestamp.type=LogAppendTime`. A topic that exists is used
  as it is, whatever its number of partitions. The user of the API needs Create and Describe on topics with the prefix
  `patternstudio.routed.` ([high-availability.md](high-availability.md) grants them); without them the change answers
  503 `route_topic_missing`, whose `details.topic` and message name the topic, and nothing is changed. Create the
  topic by hand, or grant the permission, and send the change again. Kafka takes `.` and `_` in a topic name as one
  character, so `patternstudio.routed.user_id` (`partition_by` `["user_id"]`) and `patternstudio.routed.user.id`
  (`["user", "id"]`) cannot both exist: the second answers the same 503 with `details.collides_with`, and sending it
  again does not help; use other field names for one of the two.
- **Routed topics are never deleted** by the API, also when their route is gone. An instance asks for a topic once:
  one deleted by hand while it runs is made again only after a restart of that instance. Each one has the partitions
  and replicas of the events topic, so the API makes no new one while `PATTERNSTUDIO_API_MAX_ROUTED_TOPICS` (20) topics
  with the prefix exist, whatever made them: the change answers 409 `route_limit`, whose `details` name the topic and
  the limit, and nothing is changed. A change that the checks refuse (`rule_limit`, `rule_exists`,
  `version_conflict`) is refused before its topic is made; one that fails later, rarely, leaves its topic, which counts.
  To make room, delete routed topics that no route names any more (`GET /v2/rules` answers `routed`; the config
  topic holds the routes) with `kafka-topics.sh --delete`, while no rule needs them.
- **Signed routes.** With `PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE` the route records are signed as the rules are,
  with the config topic as their topic, and at the start signed again as the rules are (after a new key pair).
- `POST /v2/rules/validate` warns that a rule is routed. The web console does not show `routed` yet, nor
  `upgraded_from`: read them in the answers of the API.

## Dry-run

`POST /v2/dry-run` replays events through a fresh engine in a child process. It touches neither the
stored rules nor live state. Give `rule` or `rule_id`, `events` and optionally `final_watermark_ms`.

- All events are of the stream `stream` ("default"). For a rule that joins several, give `streams` instead: a list
  with the stream of each event, in the same order.
- An event without `timestamp` gets its index as its time, in milliseconds. Every rule runs on these
  times: a dry-run assumes that each event arrives when its `timestamp` says.
- Time advances once, to `final_watermark_ms`, after the last event. Without it a trailing absence
  ("no payment within 10 minutes") cannot fire, and `stats.hint` says so.
- The time limit bounds time only: there is no memory limit on the child.
- `type_mismatches` lists the fields of the events whose JSON type differs from what a condition compares, because no
  comparison converts a type ([runtime](runtime.md#no-comparison-converts-a-type)). Each item has `path` (the node of
  the rule, such as `pattern.steps.0.event`), `field`, `expected` (`number`, `string` or `boolean`), `got` (`number`,
  `string`, `boolean`, `array` or `object`) and `events`, the number of events. Example: the rule `temp > 50` and two
  events `{"temp": "75"}` give `[{"path": "pattern", "field": "temp", "expected": "number", "got": "string",
  "events": 2}]`. A missing or `null` field, a `ref` and a field of an earlier step (`alias.field`) are not checked.
  The field that a window aggregates is expected to be a `number`, since a window records numbers only, and comes
  before the conditions of the window's `where`. Like every check it counts all events of the window's stream,
  including those that its `where` leaves out.
- `lint` lists what the events suggest for the rule, each as `{"code", "message"}`; the code stays, the message
  follows `Accept-Language`. `event_time_suggested`: the rule keeps state (a sequence, a window, `all_of`/`any_of` or a
  cooldown) in processing time, while an event carries a valid `timestamp`. With `"time_semantics": "event"` the rule
  follows the time written in the events; in processing time it follows the time at which they arrive. A rule of one
  event without cooldown gets no suggestion: time does not change what it matches. The web console does not show
  `lint`: it is in the answer of `POST /v2/dry-run` only.

## Alerts

- `GET /v2/alerts` returns the newest matching alerts still in memory. `cursor` of an alert, or `latest_cursor`, is the
  id to go on from in the stream.
- `GET /v2/alerts/stream` sends them live as server-sent events. Reconnect with `Last-Event-ID` to
  receive what was missed. A `gap` event says that older alerts were forgotten or that the server
  restarted; a `dropped` event ends the stream of a client that reads too slowly. Browsers'
  `EventSource` cannot send the token; use `fetch` or another client.
- `POST /v2/webhooks` registers a URL that gets every alert, or those of `rule_ids`.

**Without `--config-topic` the alert buffer and the webhook registry belong to one API process.** Without `--db` they are
lost when it stops; with it the webhooks are kept, and in embedded mode so are the newest alerts and their `seq`
([One server](#one-server)). The `seq` numbers are those of the process or of its file, so a client that reaches
another process can miss alerts. In Kafka mode the durable record is the alerts topic.

### Following alerts on any instance

With `--config-topic` the ids of the stream are cursors, for example `v1.cQ9H6A9px00.120-88-301`. They mean the
same on every instance. Treat them as opaque text.

- After a reconnection with `Last-Event-ID` (or `?last_event_id=`) the stream goes on after that position, on any instance.
  What is no longer in memory is read from the alerts topic. At most 8 streams per instance do that at the same
  time; others get 503 `too_many_replays` with `Retry-After`.
- When it opens, and in place of each heartbeat, the stream sends a frame with only an `id`. Keep that id as well: it is the
  position of a client that got no alert, or whose `rule_id` filter left them out.
- `gap` has a `cursor` in place of `oldest_seq`: alerts are lost, and the stream goes on from there. It comes when retention has
  removed alerts, or when the alerts topic was created again or lost its end. It also comes when the id is not a cursor, for example the number that
  a client of 2.0 still has; then the stream goes on with new alerts only.
- Two limits of `gap`. If the topic lost its end and new alerts reach the old offsets before the instance notices (it asks the
  brokers every 10 s), the alerts at the offsets that were used twice can be missing without a `gap`. And with an alerts topic
  that is written in transactions, a client that leaves right after an alert and returns after retention removed all up to there can get a
  `gap` although it missed nothing.
- `seq` and `latest_seq` are absent.
- After a start the memory is filled from the end of the alerts topic, up to `ALERT_BUFFER` alerts in equal parts for the
  partitions. Until then both routes answer 503 `alerts_unavailable`. Instances can list the alerts of different partitions in a different order.
- A consumer of the alerts topic that gets no partition although the topic has some (it can happen right after the topic was created) makes the
  instance not ready (`alert_consumer_ready` false in the backend info). After a minute the log has a `WARNING` that names the topic and the
  group, and the instance joins again with a new consumer. This holds with one instance too.
- Partitions that are added to the alerts topic are read from their start, and cursors from before stay valid. Keep
  to 48 partitions at most: with more, a cursor can get longer than the 1000 characters that are accepted.

**Repeated alerts are dropped.** A worker that restarts raises the alerts since its last commit again, with the same
`match_id` and `ts_ms`. An alert is a repeat if an alert with the same `match_id` came earlier in the alerts topic with a
`ts_ms` within `PATTERNSTUDIO_API_ALERT_DEDUP_WINDOW_S` of its own (900 s, 15 min, by default; inclusive). The instance
drops repeats as it reads the topic, before its memory, so `GET /v2/alerts`, the stream and the webhooks never get them;
they count in `patternstudio_alert_repeats_dropped_total`. The rule depends only on the topic, so every instance and every
restart agrees:

- After a start, and when a stream or a webhook reads old alerts from the topic, the instance first reads back the alerts of
  one window before its position (by record time, which a worker of 3.0 sets to `ts_ms`). A copy that comes much later than
  the alert it repeats costs one more readback then.
- One set for the whole topic, not one per partition: a copy that lands in another partition, because partitions were
  added to the alerts topic or a producer uses another partitioner, is a repeat too. Which of two such copies a
  client gets can differ between instances, but it gets one.
- An instance remembers the alerts of a partition while their `ts_ms` is at most four windows older than the second newest
  alert time it read there (not the newest: one alert with a time far in the future, from a worker with a wrong clock, does
  not make it forget the partition, also when the worker raises it again; two with different times do). A copy that comes later than that is not recognised, and nothing is read back for it.
- Past 200 000 remembered alerts in one set (the instance, and each stream or webhook while it reads old alerts) the oldest
  are forgotten, and the rule is best effort; the first time is logged as a `WARNING`.
- A readback reaches at most four windows behind the second newest alert time of each partition of the memory, and stops after 30 s (logged as a
  `WARNING`); a repeat of an alert further back is then not recognised.
- Without `--config-topic` the instance shows the alerts from its start on, and drops repeats among them and of the alerts
  of one window before its start. With one server (`--embedded --db`) the alert log drops every alert whose `match_id` it
  holds ([One server](#one-server)).
- The Python SDK's stream drops a repeated `match_id` as well. Own readers of the alerts topic can use
  `patternstudio.runtime.dedup.AlertDedup`, with `Readback` for the start.

**The record time of an alert is its `ts_ms`** (since 3.0; a worker of 2.1 wrote the time of sending). So the readback can
find where to begin. It has side effects for alerts whose `ts_ms` is old, such as those of event-time rules during a
backfill, or an absence that was due long ago: retention by time (`retention.ms` of the alerts topic) can delete them
sooner than their sending suggests, and a webhook that has not got them yet counts them in `patternstudio_webhook_lost_total`;
a broker with `log.message.timestamp.before.max.ms` or `log.message.timestamp.after.max.ms` (Kafka 3.6 and later; check the
defaults of your version) refuses records whose time is further off, and the worker then fails to write the alert: it tries
again and does not go past it. The Kafka 3.8 of the Compose files leaves both unlimited. Kafka 4.0 sets
`log.message.timestamp.after.max.ms` to one hour by default (KIP-937; not tested here, as Kafka 4 runs only in the nightly
job), so an alert whose `ts_ms` is more than an hour ahead of the broker's clock would stop its worker there. Keep `retention.ms` of the alerts topic well above the oldest `ts_ms` you expect, and leave those two broker
settings unlimited for the alerts topic.

An alert has two times, in epoch milliseconds. `ts_ms` is when the match happened, or when an absence was due. `emitted_at_ms` is when the alert
was sent, by the clock of the worker (embedded mode: of the server). After an outage it can be much later, and it differs when an
alert repeats. Alerts sent by a worker of 2.0 and the matches of a dry-run do not have it.

Without `--config-topic` webhook delivery is best effort: 3 retries for 5xx, 408, 429 and connection errors, redirects are not
followed, and a full queue drops the oldest alerts (dropped alerts count as delivered for the progress of
[One server](#one-server)). In every mode, URLs that resolve to private, loopback or other
non-public addresses are refused, and the address is checked again before each attempt.
`ALLOW_PRIVATE_WEBHOOKS` lifts this for internal receivers. `WEBHOOK_USE_ENV_PROXY` weakens it,
because the proxy resolves the host name again.

**`http://` only to loopback.** An `http://` URL is refused with 422 `webhook_http_refused` unless every address of its host is
a loopback address (`127.0.0.0/8`, `::1`; loopback also needs `ALLOW_PRIVATE_WEBHOOKS`). The addresses are checked again before
each attempt, so a name that later points elsewhere is blocked and counted in `dropped_blocked`. `WEBHOOK_ALLOW_HTTP=true` lifts
this; then the alerts and the header values travel unencrypted, and the API logs a warning that names the webhook when it
is registered. Use `https://`.

### Signed deliveries

`POST /v2/webhooks` answers with a `secret` (`whsec_` and 43 characters). It is in that answer only: `GET` shows
`signed: true` and never the secret. Store it in the receiver. Each request of the webhook has these headers:

| Header | Value |
|---|---|
| `PatternStudio-Signature` | `t=<unix seconds>,sha256=<hex>`; during a rotation `t=<unix seconds>,sha256=<hex>,sha256=<hex>`, the new secret first |
| `PatternStudio-Match-Id` | the `match_id` of the alert (percent-encoded if a header cannot hold it) |
| `Idempotency-Key` | the same |
| `PatternStudio-Delivery-Attempt` | `1` for the first attempt, then `2`, `3`, ... |

`<hex>` is the HMAC-SHA256 of the text `t`, a dot and the body, with the UTF-8 bytes of the whole secret (`whsec_` included)
as the key. The body is the exact bytes of the request: check the signature before you parse it. Each attempt is signed
again with its own `t`.

A receiver accepts a request when:

1. one `sha256` of the header equals the HMAC for one of its secrets (compare in constant time);
2. `t` is at most 300 s from its clock (`|now - t| <= 300`);
3. it has not accepted the `match_id` of the body before. Keep the accepted ones for at least 300 s, so that a
   captured request cannot be sent again, and for as long as the API may still repeat an alert (retries go on for more
   than an hour with `--config-topic`), so that repeats are dropped.

A request that fails 1 or 2 gets 4xx and is not used. One that fails 3 is a repeat of an alert that was accepted: answer
2xx, or the API tries it again, and do nothing else. The `match_id` to check is the one in the signed body; the headers
are not signed.

Test vector (the API's tests check that this block is right):

<!-- test vector -->
```text
secret: whsec_AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8
t: 1767225600
body: {"match_id":"m1"}
signed: 1767225600.{"match_id":"m1"}
PatternStudio-Signature: t=1767225600,sha256=2500155f49298b35a44b7502ff4807669d8acc07bbab6a33b7215264473d2901
```

The secret is the base64url of the bytes 0 to 31. With OpenSSL:

```bash
printf '%s' '1767225600.{"match_id":"m1"}' \
  | openssl dgst -sha256 -hmac 'whsec_AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8'
```

A receiver with the SDK (`pip install "patternstudio[sdk]"`), here with the standard library's HTTP server:

```python
from http.server import BaseHTTPRequestHandler, HTTPServer

from patternstudio.sdk import WebhookVerificationError, verify_webhook

SECRETS = ["whsec_..."]  # during a rotation: the new one and the old one
seen: set[str] = set()  # match_ids; in a real receiver, a store that forgets them after a while


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        try:
            match_id = verify_webhook(SECRETS, self.headers, body, seen=seen)
        except WebhookVerificationError as exc:
            # a repeat was taken before: say so, or the API sends it again
            self.send_response(200 if exc.reason == "repeat" else 400)
            self.end_headers()
            return
        print("alert", match_id)  # parse and use body here
        self.send_response(204)
        self.end_headers()


HTTPServer(("127.0.0.1", 8080), Receiver).serve_forever()
```

`verify_webhook(secrets, headers, body, tolerance_s=300, now=None, seen=None)` returns the `match_id`, or raises
`WebhookVerificationError` with `reason` `missing` (no signature header), `malformed`, `mismatch`, `expired` or `repeat`.
It needs only the standard library (`patternstudio.runtime.webhook_signing`) and is the reference for the rules above.
Without the SDK, a shorter version in Python:

```python
import hashlib, hmac, json, re, time

def verify(secret: str, header: str, body: bytes) -> str:
    parts = [p.partition("=")[::2] for p in header.split(",")]
    [t] = [v for k, v in parts if k == "t" and v.isdigit() and len(v) <= 20]
    hexes = [v for k, v in parts if k == "sha256" and re.fullmatch(r"[0-9a-f]{64}", v)]
    mac = hmac.new(secret.encode(), f"{t}.".encode() + body, hashlib.sha256).hexdigest()
    if not any(hmac.compare_digest(v, mac) for v in hexes):
        raise ValueError("signature")
    if abs(time.time() - int(t)) > 300:
        raise ValueError("expired")
    return json.loads(body)["match_id"]  # then refuse a match_id seen before
```

**Rotation.** `POST /v2/webhooks/{id}/secret` (scope `admin`) answers `{"secret": "whsec_...", "previous_valid_until_ms": ...}`.
For 24 h each request carries two signatures, by the new secret and by the old one; then only the new one. Give the
receiver the new secret within that time and keep the old one until then. A second rotation within the 24 h forgets the
oldest secret at once. The rotation counts from the next attempt, also for a delivery that is retried. If a rotation
answers 503 `outcome_unknown` and you send it again, the second answer has another secret and the first one may already
be the previous: install the secret of the **last** answer in the receiver at once.

**Webhooks without a secret.** Webhooks registered with 2.1 have none: they are delivered unsigned until they are rotated.
`patternstudio_webhooks_unsigned` counts them, `GET` shows `signed: false`, and the instance that delivers one logs a
warning when it begins. Their URL and headers are stored encrypted as those of a new webhook, once an instance of 3.0
has moved the config topic or the SQLite file.

### Webhooks of several instances

With `--config-topic` webhooks survive a restart, and every alert is sent **at least once**.

- **Who sends.** One instance delivers each webhook. If it stops or dies, another one goes on from where it was, also if all
  were stopped for a while. `GET /v2/webhooks` shows `owned: true` and the numbers on that instance only; the others answer `owned: false` and
  `stats: null`.
- **An instance that is not fit to deliver gives its webhooks away.** That is so before it has read the alerts topic, and when for more than 45 s it does
  not get what is new there or cannot confirm that it knows all webhooks, for example because a newer release wrote the config topic. It takes part again
  when that is over. The log says why, and `webhook_delivery_up` is 0. If this is true of every instance, no webhook is delivered, and nothing is skipped.
  A transaction in the alerts topic that stays open does not count: no reader gets its records before it ends, so the brokers are asked for the ends as
  a reader with `read_committed` sees them. The other partitions go on being delivered. A partition that the brokers do not name in three looks in a
  row (about 30 s), for example one without a leader, no longer counts as one that the instance does not get: its alerts come when it is back.
- **An instance without partitions of the webhooks topic** is fine if the other instances have all of them. If for a minute it has none while some have
  no owner in the group `patternstudio-api-webhooks`, the log has a `WARNING` that names the topic and the group, `webhook_delivery_up` is 0, and it joins
  again with a new consumer. To ask the group it needs Describe on it, which Read gives. The question holds up the delivery for 5 s at most; each
  of its calls may take 10 s, for a connection with TLS and SASL, and a later answer counts at the next look.
- **Repeats.** Repeats in the alerts topic are never sent (see [Alerts](#alerts)). After a change of the instance an alert can be sent again. Each request has the headers `Idempotency-Key` and
  `PatternStudio-Match-Id` with the `match_id` of the alert, and the signature (see [Signed deliveries](#signed-deliveries)): remove repeats by it. Alerts of different partitions can arrive in another order than they were written.
- **Beginning.** A new webhook gets the alerts that are written after its creation. If the instance has not read the alerts topic
  yet, `POST /v2/webhooks` answers 503 `alerts_unavailable`.
- **A receiver that fails.** No answer within 5 s, 5xx, 408, 425 and 429 are repeated after 1 s, 2 s and so on up to 5 min, for one hour.
  Then the alert is dropped and counted, and the next one follows. Other answers than 2xx drop it at once. A change of the instance begins the hour again.
  Meanwhile the later alerts of that webhook wait in the alerts topic; other webhooks are not delayed.
- **Lost alerts.** If the alerts topic deletes alerts before their turn, they are counted in `lost`. The number can be too high: it includes
  alerts of rules that the webhook does not want. So retention must be longer than a receiver may be down. If the alerts topic is deleted and created
  again, what was left of the old one counts too, or 1 if no instance was running and nobody knows the number.
- **Far behind.** What an instance no longer has in memory is read from the topic, for at most 4 webhooks of an instance at the same time. The others wait for
  their turn.
- **Slow receivers do not disturb the group.** The requests run in threads of their own. An instance that Kafka has not confirmed as the owner in the last 10 s
  sends nothing until it is confirmed again.
- **Do not change the number of partitions of the webhooks topic.** It decides where the progress of a webhook is, so webhooks would begin again
  at their creation. If the topic is deleted, the same happens.
- **Each deployment needs its own webhooks topic.** If two of them use one Kafka cluster, start at least one with another `--webhooks-topic`; all instances of one
  deployment need the same. Two deployments that share the topic leave the records of the other alone, but each delivers only a part of
  its webhooks. When an instance finds records of another config topic there, the log has an error.
- **The progress belongs to the name of the config topic.** A config topic that is copied to a new name, or a `--config-topic` that changes,
  begins every webhook again at its creation, so alerts are sent again; the records of the old name stay, and the error about another config topic
  comes back at each change of the owner. Records of early test builds of 2.1 have no name in their key; they are ignored the same way, and the error names config topic `''`.

## Regular expressions

The `regex` conditions of rules run on [RE2](https://github.com/google/re2) (the `google-re2` package), which
never backtracks: the time of a search is at most proportional to the length of the text times the size of the
pattern, and never explodes. `(a+)+$`, `(x|xx)*y` and `a*a*a*$b`, which can take seconds or hours in Python `re`,
take microseconds. For large patterns the measured growth with the length of the text is higher than linear (see
the table below).

**What is refused.** Every pattern that RE2 supports is accepted. These constructs are not, and the rule is
refused with 422 `regex_unsupported` (a stored rule of 2.1 that has one becomes a broken version, as with
`invalid_literal`). The message names the construct and its position in the pattern, counted from 0:

| Construct | Example | Message |
|---|---|---|
| Backreference | `(a)\1`, `(?P<x>a)(?P=x)` | `a backreference at position 3` |
| Lookahead | `a(?=b)`, `a(?!b)` | `a lookahead at position 1` |
| Lookbehind | `(?<=a)b`, `(?<!a)b` | `a lookbehind at position 0` |
| Possessive repeat | `a*+`, `a{2}+` | `a possessive repeat at position 1` |
| Atomic group | `(?>a)` | `an atomic group at position 0` |
| A pattern that needs more than 1 MiB in RE2 | `\pL{1000}`, `.{1000}` 8 times | `pattern too large: RE2 needs more than 1024 KiB for it` |

```
regex in an event pattern outside a sequence is not supported: a lookahead at position 1
```

Anything else that RE2 cannot read gets the same code with its reason: `invalid regex: missing ): (`.

**Per rule**, the same code refuses more than 64 `regex` conditions with a literal pattern, or literal patterns
that have more than 16 000 characters together (checked before any is compiled):

```
a rule may have at most 64 regex conditions, this one has 65
the regexes of a rule may have at most 16000 characters together, these have 16001
```

**Differences from Python `re`.** A pattern that both accept can match differently:

- `\d`, `\w`, `\s` and `\b` are ASCII only: `^\d$` does not match the Arabic-Indic digit `٣`, and `\w` does not
  match `é`. Write `\pN` for any digit, `\pL` for any letter, or a class such as `[\w\pL]`. `(?i)` folds case
  beyond ASCII in both (`(?i)é` matches `É`).
- `\s` does not match the vertical tab `\v` in RE2.
- `$` without `(?m)` matches only at the end of the text; in `re` also before a final line break.
- `[[:alpha:]]` is a POSIX class in RE2; in `re` it is the set `[:alph` followed by `]`.
- `\Z`, verbose mode `(?x)` and comments `(?#...)` do not exist: such a pattern is refused. Write `\z` for the end.
- `a{,3}` and `a{,}` are repeats in `re` and text in RE2. PatternStudio rewrites them to `a{0,3}` and `a{0,}`
  before compiling, so they keep the meaning of `re`; `a\{,3}` and `[{,3}]` stay text.

**Time and memory.** The engine searches a condition once per event. Texts are limited by `MAX_EVENT_STRING_LEN`
(256 by default) on ingestion and in dry-runs. Each pattern may take 1 MiB in RE2. Compiled patterns are kept for
the 128 most recent ones, refused ones too (a pattern that a `ref` takes from an event is compiled once). So in the
worst case, large patterns that `ref` takes from the events, they hold about 128 MiB in each process (API or worker):
count it in its memory limit. Measured
on 2027-01-01 on an Intel i7-13620H under Windows, Python 3.12, `google-re2` 1.1.20261208:

| | |
|---|---|
| Slowest search of the corpus (`tests/unit/engine/data/regex_corpus.json`, 209 searches, median of 7) | 0.003 ms |
| Largest pattern accepted (`.{1000}` 7 times), text of 256 characters | 0.4 ms |
| The same, 1 024 characters | 5.3 ms |
| The same, 4 096 characters | 81 ms |
| Refusing a pattern as too large | 4 ms |
| A rule at the budget: 64 such patterns, 14 720 characters: compiling them | 0.22 s |
| The same: memory of the process after compiling and searching | 11 MiB more |
| The same: one event of 256 characters through all 64 | 24 ms |

`tests/unit/engine/test_re2.py` checks that every search of the corpus takes less than 10 ms.

**What is not bounded:**

- **The sum over rules.** An event costs the sum of the conditions that look at it, and every rule may spend the
  budget above: 1 000 rules (`MAX_RULES`) at the budget would take about 24 s for one event, and a compile cost and
  memory of their own (about 11 MiB and 0.2 s each in the measure above). In embedded mode this also holds up the
  other requests of the process.
- **Events that do not come through this API.** The Kafka workers do not limit the length of texts: another
  producer on the events topic can send a longer one, and the time grows with its length, as above.

## AI generation

`POST /v2/ai-generate` turns `{"text", "lang"}` into a rule and its explanation. It never stores or
deploys anything: a person should read the explanation, then create the rule. Check `valid`, since the
answer is 200 also when no valid rule came out.

With `"rule"` in the body, `text` says what to change in that rule ("change the time limit to 5
minutes") and the answer is the whole changed rule. The rule passes the same checks as in
`POST /v2/rules` before the provider is called, and may have at most 6 000 characters as JSON (413
`rule_too_large`), because the answer of the model has a limit too. The model is told to change nothing else and to keep the `id`, but the server does not
check that: compare the two rules before you replace the old one. In the SDK:
`client.ai_generate(text, rule=rule)`.

It is off (503 `ai_not_configured`) until the extra is installed and both variables are set:

```
pip install -e ".[api,ai]"
export PATTERNSTUDIO_API_AI_PROVIDER=gemini
export GEMINI_API_KEY=...
```

With the compose file, set the two variables in the environment that runs `docker compose`; never write
the key into the file. Limits: 10 requests per minute and token with bursts of 5
(`AI_RATE_PER_MIN`, `AI_BURST`), 4 at once (`AI_MAX_CONCURRENT`), 2 000 characters
(`AI_MAX_TEXT_CHARS`), at most 2 048 output tokens, 3 model attempts of 20 s each (`AI_MAX_ATTEMPTS`, `AI_TIMEOUT_S`). A request
that ends in a provider error still counts; one that ends in `busy` does not.

- **The provider is a small PoC adapter, easy to replace** (`patternstudio/nl/gemini.py`, one class
  implementing `NLProvider`). It uses the maintained `google-genai` package (extra `ai`). The model
  is `PATTERNSTUDIO_API_AI_MODEL` (1-100 characters of `A-Za-z0-9._/-`), default
  `gemini-3.5-flash-lite`.
- **Tried against the live service on 2026-12-25, by hand.** The default model answered in 1 to 8 s
  with valid rules that said what was asked, for seven English and Spanish sentences. `gemini-3.8-flash`
  took 24 to 72 s, answered 503 or 504 at times, and gave no rule within 45 s in three tries: a slower
  model needs a higher `AI_TIMEOUT_S`. Models get retired; run
  `GEMINI_API_KEY=... python scripts/gemini_smoke.py` to check the model and the latency with a real
  call. It is not part of the test suite.
- The SDK's timeout applies per connection phase, not to the whole call, so the adapter also stops
  waiting after `AI_TIMEOUT_S` plus 2 s and abandons the worker thread. It asks the SDK for a single
  attempt; `AI_MAX_ATTEMPTS` repeats only replies that are not a valid rule, not failed calls.
- When the provider fails the client gets 502 `ai_provider_error`, whatever the reason. The log line
  `ai-generate` has the HTTP status of the provider as `provider_status`: 429 is a quota, 503 an
  overloaded service, `-` no answer in time or no HTTP answer.
- The text, and the rule to change, are sent to Google. Do not put secrets in them.
- **Prompt injection is contained, not prevented.** The model's output passes the same checks as a
  rule from a user, so it cannot get an invalid rule or a refused regex accepted, and it triggers no
  action. But a hostile text can still produce a valid rule that does something other than asked.
- How often the generated rule is the intended one has not been measured.

## Logs and metrics

`serve` writes everything to stderr. Requests are logged by `patternstudio.api.access`, one bare JSON
object per line with `request_id`, `method`, `route`, `status` and `duration_ms`. Other lines have a
time, level and logger name, so a log collector must accept both kinds. The route is the template
(`/v2/rules/{rule_id}`), never the real path.

Tracebacks and exception texts are removed, because they can quote a request: an error line ends with
the exception type only. Under another server or logging setup that protection is yours to add.
The lines of the Kafka library about connections name broker addresses. They come from the logger
`patternstudio.kafka.client`, at most one per minute of each kind and client, with the number of lines left
out.

Every response has an `X-Request-ID`; a valid one sent by the client is kept.

`GET /v2/metrics` is in Prometheus format and **needs a token**. The names start with
`patternstudio_`: `http_requests_total`, `http_request_duration_seconds`, `ingest_events_total`,
`alerts_emitted_total`, `ai_generate_attempts_total`, `ai_generate_failures_total`,
`rules{deploy_status}`, `webhook_events{outcome}`, `webhook_queue_depth`, `sse_subscribers`,
`sse_stalled_dropped_total`, and in Kafka mode `rules_position`, the offset after the last rule change, and `topics_not_durable`, how
many topics at least [do not survive a lost broker](runtime.md#topics-and-a-lost-broker) (absent if none is known to be weak and some could not be read). In Kafka mode also `certificate_days_left{file}` for the certificate files of the connection, below 0 once expired, and `certificate_unreadable{file}`; below 30 days the log warns at the start and once a day. With `--config-topic` also
`config_foreign_rule_records_total`: alert on any increase, and `config_reader_up{topic="config"|"rules"}`: alert on 0.
Also `config_records_unknown_total`, records of a kind that this release does not know (written by a newer release:
upgrade this instance), and `config_records_unreadable_total`, records that cannot be read (the log names the
offset). Both are skipped; alert on any increase.
Then this instance no longer knows what is new in that topic, for example because the topic was made again: with
`config` it refuses changes, with `rules` it no longer finds foreign records. The log says why.
The instance that delivers a webhook also has `webhook_oldest_undelivered_seconds{webhook}`, `webhook_dropped_total{webhook}` and
`webhook_lost_total{webhook}`, by the id of the webhook. Every instance has `webhook_delivery_up`: 0 means that it does not take part in the delivery, and the log says why.
For alerts that are no longer in memory, the age is that of the oldest one that still is; the real one is higher.

One server also has `event_repeats_dropped_total`, the events of a batch sent again with its `Idempotency-Key` that
counted once, and `event_dedup_keys_shed_total`, keys forgotten because of the bound of 200 000: alert on any
increase of the latter, as a resend of such a key counts again.

- Alert on `rules{deploy_status="failed"}` above 0. If the store cannot be read there are no `rules`
  samples, and an error is in the log, so alert on `absent(patternstudio_rules)` too.
- `webhook_events` is a gauge: deleting a webhook lowers it, and with `--config-topic` so does another instance that takes it over.
- With `--config-topic`, alert on `webhook_delivery_up` of 0 for some minutes, on a high `webhook_oldest_undelivered_seconds`, on any increase of the other two, and, if there are webhooks, on
  `absent(patternstudio_webhook_oldest_undelivered_seconds)`: then no instance delivers.
- An alert stream is counted when it ends, and its duration is that of the connection.

## Python SDK

```python
from patternstudio.sdk import Client

with Client("http://127.0.0.1:8000", token) as client:
    client.rules.create(rule)               # a dict or a patternstudio Rule
    result = client.ingest(events)          # split into batches by the server's limits
    for alert in client.stream_alerts():    # reconnects by itself
        ...
```

- **Retries.** GET, PUT and DELETE are tried up to 3 times on connection errors, timeouts, 502 and 503,
  with a growing pause between tries. A POST is sent once: it could create or pay for something
  twice. Only a refused connection, after which nothing was sent, is tried again for a POST, at the next
  address. Events are the exception, below. Neither is a 429 retried: catch `RateLimited` and wait
  `retry_after_s`.
- **Ingestion.** `ingest(events, stream="default", *, retry_events=True, deadline_s=None)` returns
  `{"accepted", "rejected", "failed", "warnings"}`, with the indexes of the events as given, over all batches.
  Each batch gets a fresh `Idempotency-Key` (a UUID), and after a timeout, a lost connection, 502, 503 or a 202 with
  `failed` the whole batch is sent again with the same key, at the next address after a failure, with a pause of
  `backoff_s` (0.25 s) doubled each time, at most `max_backoff_s` (10 s) and at least a `Retry-After` up to that. The
  server counts what it stored already once ([Sending a batch again](#sending-a-batch-again-idempotency-key)), so
  the answer of the last try counts for the batch. A batch is tried `max_attempts` times (3), or with `deadline_s`
  until no try could start within that many seconds of the call. `retry_events=False` sends each batch once,
  without a key, as 2.1 did by default: then send the events of `failed` again yourself.
- **Servers older than 3.0** ignore the key. Their 202 has no `idempotency_key`, so the SDK then sends only the
  events of `failed` again, without a key, as 2.1 did. After a timeout, a lost connection, 502 or 503 there is no
  answer to tell, and the whole batch goes again: an older server then stores again the events it had stored.
- **`IngestError`** is raised if a batch still fails. `failed_from` is the first event of that batch; after a
  connection error, an `invalid_response` or a 5xx the server may still have accepted some of it. `accepted` counts
  the events of it that a 202 confirmed, not those that a try without an answer may have stored. `IngestError.failed` lists the events that were not stored and are worth sending again, of the
  batches before and, when a 503 names them, of the failing one.
- **Errors.** `AuthError`, `RateLimited` and `ApiConnectionError` are kinds of `ApiClientError`, which
  has `status`, `code`, `message` and `details`. `IngestError` is separate: catch both. `status` is 0
  when there was no usable answer: `connection_error`, `invalid_response` (cannot be decompressed) or
  `invalid_url`. An id that cannot be part of a path (`""`, `"."`, `".."`) is a `ValueError`.
- The token is only sent to the addresses given to the client, redirects are not followed, and it does not appear in
  `repr` or in errors: `code`, `message` and `details` have it replaced by `***`. An address with a user or
  password in it is refused (`ValueError`); the error does not repeat the address.
- **Proxies.** The client's own `httpx.Client` ignores `HTTP_PROXY`, `HTTPS_PROXY` and the other proxy
  settings of the environment (`trust_env=False`), so the token goes to the addresses and nowhere else. To go
  through a proxy, pass your own `http=httpx.Client(proxy=...)`; then the proxy gets the requests too, and with
  `http://` addresses it reads the token.
- **Repeats.** `stream_alerts` drops an alert whose `match_id` it yielded before with a `ts_ms` within
  `dedup_window_ms` (15 min, as the server), also when it comes with another `seq` or after a reconnection.
- **Timeout.** `timeout_s` is 15 s, longer than the default `INGEST_TIMEOUT_S` of the server. Raise it above a
  higher `INGEST_TIMEOUT_S`: `docker-compose.ha.yml` sets 30 s, so use `timeout_s=40` there.
- **TLS.** `verify=` takes `False`, the path of a CA file or an `ssl.SSLContext`, for an API that serves a
  certificate of a private CA (`serve --tls-cert`): `Client("https://node1:8000", token, verify="ca.pem")`. With
  your own `http=httpx.Client(...)` set it there instead; giving both is a `ValueError`, and so is `verify` with
  `http://` addresses only, where it would do nothing. `verify=False` gives a `UserWarning`: anyone on the way
  could then read the token.

### The SDK with several instances

Give the client the addresses of all instances of one deployment, all `http` or all `https`:

```python
addresses = ["https://node1:8000", "https://node2:8000", "https://node3:8000"]
with Client(addresses, token, verify="ca.pem", timeout_s=40) as client:  # above INGEST_TIMEOUT_S: 30 s in docker-compose.ha.yml
    ...
```

- **It stays on one address while that works.** `client.base_url` is the one in use.
- **A refused connection** means that nothing was sent: every call goes on at the next address at once,
  POSTs too. Only when every address refused does it raise `ApiConnectionError` (an idempotent call first
  pauses and goes round again, up to `max_attempts` rounds).
- **After a timeout, another broken connection, 502 or 503**, the request may have been carried out. Only GET,
  PUT and DELETE go on at the next address, for `max_attempts` rounds over the addresses (3), with a pause
  of `backoff_s` (0.25 s) doubled each round, at most `max_backoff_s` (10 s) and at least a `Retry-After` up to
  that. A POST of a rule, a dry-run or `ai_generate` is not repeated: its error is raised.
- **Events** are sent again by `client.ingest(events)` (`retry_events=True`), always the whole batch with its
  `Idempotency-Key`: at the same address after a 202 with `failed`, at the next one after a timeout, a lost
  connection, 502 or 503. The workers of 3.0 drop the events already stored, whichever instance wrote them
  ([Sending a batch again](#sending-a-batch-again-idempotency-key)). A batch is tried up to `max_attempts` times,
  or until `deadline_s`.
- **A retried `replace(..., expected_version=n)` that gets 409 `version_conflict`** reads the rule: if it is the
  rule that was sent, the earlier try had been carried out, and the answer of that read is returned. It has the
  shape of `GET /v2/rules/{id}`: no `rules_position`, and a `version` that can be above `n + 1` when others wrote
  the rule in between and then wrote it back. The config position of the lost answer is not learnt, so a read on
  another instance right after may not show it yet. Any other content raises the 409, and so does a failing read
  (its error is the `__cause__`). The rules are compared with their defaults, as the server compares them.
- **Your own changes are always seen.** Every answer of a change has `PatternStudio-Config-Position`. The client
  keeps the highest one (`client.config_position`, never lowered) and sends it with every request, so an
  instance that has not read that far waits up to 2 s, then answers 503 `not_caught_up`, and the client asks the next one.
  Values above 2^63-1 are ignored.
- **A position that no instance reaches.** If every address answers `not_caught_up` in one round, the client drops
  the position it sent and raises that 503, so the next call starts without one. This happens after the config
  topic was created again or restored, or when the client is pointed at another deployment: there the numbers
  start again. In those cases call `client.reset_config_position()`, or make a new `Client`; otherwise the first
  read takes up to 2 s per address before it fails once.
- **Stale instances.** A read answered with `PatternStudio-Stale` (the instance could not confirm its state for
  so many seconds) is asked of at most two other addresses, and a fresh answer is preferred; if all are stale, the
  freshest. The search ends at the first of them that fails or times out. When all instances are stale (a broker
  outage) every read is sent up to three times, so it costs more requests. `client.stale_s` is that header of the
  last answer in the calling thread, `None` for a fresh one.
- **The alert stream** goes on at the next address after a refused or broken connection, a 502 or a 503, with
  `Last-Event-ID` set to the last id: of an alert, or of a frame with only an id, which the stream sends when it
  opens and in place of heartbeats. `last_event_id=` takes such a cursor (`"v1.<topic id>.120-88-301"`) or a
  number, and sends it as text; one with a line break, or that is not printable ASCII, is a `ValueError`. Up to
  `max_reconnects` (5) reconnections in a row without progress are made, with the same pauses, but a refused
  address is passed at once; then `ApiConnectionError`. Progress is an alert, a gap, an id that moved, or a second
  frame on one connection (a heartbeat). So in practice progress needs an alert, or a connection that lived for one
  heartbeat (15 s): six connections in a row that end sooner without an alert end the stream with the default
  `max_reconnects`; raise it where kills or restarts come in quick series. A single server sends heartbeats as
  comments, which never count, as in 2.0.
- A gap is yielded among the alerts: `{"event": "gap", "cursor": "..."}` with `--config-topic`, else
  `{"event": "gap", "oldest_seq": n}`. Alerts were lost before it; check for it.
- **Threads.** A client may be shared between threads: the address in use and the position are guarded by
  a lock. Each thread has its own `stale_s`. There is no async client.
- With one address everything works as in 2.0, except the longer timeout, the fields `failed` and `warnings`
  of `ingest`, `IngestError.failed`, cursors as `last_event_id`, the proxies of the environment, which are no
  longer used, and `IngestError.rejected`: after a 503 with `details.failed` it also holds the other events of
  the batch, with the reason `not stored; the server answered 503 and gave no reason for this event`. An answer
  of the events that names events which were not sent raises `IngestError` with `invalid_response`.

Known limitations:

- `rules.delete` that was retried after a try whose answer was lost once sent, or after 503 `outcome_unknown`, and
  then gets `rule_not_found` returns as if it had deleted the rule, because that try may have done it; another
  client's delete in the meantime looks the same. After answers that say nothing was done (`not_caught_up`, a 502
  of a load balancer and other 502 or 503 answers) `rule_not_found` is raised, so a misspelled id is noticed. Other DELETEs (streams, webhooks) can still raise their not-found error after a retry. A retried PUT without
  `expected_version` cannot tell its own earlier try from another change: it just writes the rule again,
  which adds no version when it is the same.
- Inside `ingest`, an auth or rate limit error arrives as `IngestError.cause`.
- One event above the body limit aborts `ingest` instead of being rejected alone.
- The server's limits are read once per client.
- With your own `httpx.Client`, `timeout_s` applies only to `stream_alerts`, which overrides the
  timeouts of that client.
- A 503 that says nothing was done (`not_ready`, `ingest_busy`, `rules_busy`) is not tried again for a POST
  either: the client does not read the codes.
- With `retry_events=True`, an `IngestError` after an earlier try of the same batch does not say which of its
  events that try stored: they are counted in `accepted` only. And if that earlier try was a 202 with `failed`,
  and the next try of those events fails without naming any (a timeout, a 502), those events are in neither
  `failed` nor `rejected` of the error. Their fate is unknown: send the batch from `failed_from` again if repeats
  are acceptable, or read the alerts to see what arrived.

### The web console with several instances

The console in `/ui/` has one address, the one it was loaded from, normally a load balancer.

- It keeps the highest `PatternStudio-Config-Position` of the tab (also over a reload) and sends it with every
  request. A 503 `not_caught_up` is tried again once, after `Retry-After`; then the position is dropped and the
  error shown, so that a position that no instance reaches does not stay.
- **Behind one address that is a single round of two tries, on whichever instances the load balancer picks.**
  If both reach an instance that lags more than about 5 s (but less than the 30 s after which it says it is
  stale), the read shows the error, and the next read on that instance goes without a position and can show a
  rule as it was before the change. Reloading after a few seconds shows it.
- A read answered with `PatternStudio-Stale` shows a notice; it stays for 10 s after the last such answer, so
  that a stale and a fresh instance answering in turn do not make it come and go.
- Alerts are followed by cursor, told apart by `match_id` and shown newest first by `ts_ms`. A `gap` (also
  after retention, or a topic created again) shows a notice.

## What is NOT verified

**What ran for this guide** (2027-01-02, Windows 11, Python 3.12, no broker):

| Command | Result |
|---|---|
| `pytest tests/unit` | `1 failed, 5464 passed, 12 skipped in 826.40s`, no test marked to fail; the failed one, `test_one_server_equals_a_worker_with_event_time`, passed alone |
| `mypy patternstudio` | `Success: no issues found in 130 source files` |
| `ruff check .` | `All checks passed!` |
| `ruff format --check .` | `398 files already formatted` |

The Kafka integration tests are not in this table, because they need a broker; what they cover, and what ran on three
brokers, is in [runtime.md](runtime.md#what-is-not-verified). The suite includes `tests/unit/test_examples.py`, which runs
both scripts of `examples/`, the API one against a real embedded server process. The quick start of the README of 2.1.0
ran in a new clone on 2026-12-30, with Python 3.14.6: the install, the four steps in the console, curl, PowerShell 5.1,
the Python client, both examples, both demos, and the Compose stack with the alerts topic. The quick start of 3.0.0b1
has not been run by hand in a new clone yet. In 2.1 the ruff commands left out other directories, which held the code of version 1;
from 3.0 they run on the whole repository (`ruff check .`, `ruff format --check .`).

**Not verified:**

- Anything on real machines or on arm64, and CI on GitHub: see [runtime.md](runtime.md#what-is-not-verified), which lists
  the runs that are still to be done.
- Several API instances behind a load balancer on real machines: HAProxy and nginx ran in Docker in front of
  instances on one computer ([high-availability.md](high-availability.md#load-balancers)).
- Load beyond one machine: one 5-minute soak per mode on one Windows machine with a single broker
  over loopback (see [load-test.md](load-test.md)); no TLS, no regex-heavy rules, no multi-broker run.
- A start with 1 000 rules, and a real fatal error of the Kafka client.
- `ai-generate` beyond a handful of sentences: the service was tried by hand with seven, and how often the
  generated rule is the intended one has not been measured.
- Webhooks over TLS with a real certificate, or to a public host.
- The web console in a browser with the self-signed certificate of `--tls-self-signed`: the tests connect the SDK
  with it.
- The import of a real rule database of 2.0 that was in use: the tests import databases that the API of 2.0.0 made.

## What is not done

- Reference tables.
- The evaluation set for AI generation, the work on its prompt, and the step where the user confirms
  the explanation.
- MQTT, and WebSocket ingestion.
- Permissions per rule, users and tenants (a token has scopes per route).
