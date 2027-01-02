# Security

## Reporting a problem

Do not describe a vulnerability in a public issue. Report it privately on GitHub: open the
[Security tab](https://github.com/JesusRosaB/PatternStudio/security) of the repository and choose
**Report a vulnerability**. If that button is not there, open an
[issue](https://github.com/JesusRosaB/PatternStudio/issues) that only asks for a private contact, with no
details.

Please include the version or commit, how the software was started (embedded or Kafka), and the steps
that show the problem. There is no guaranteed response time.

## Supported versions

| Version | Fixes |
|---|---|
| 3.0.x | yes |
| 2.1.x | security fixes until 6 months after 3.0.0 |
| 2.0.x | no |
| 1.x | no |

From 2.1, see [Upgrade from 2.1](docs/high-availability.md#upgrade-from-21); from 2.0, go through 2.1
([Upgrade from 2.0](docs/high-availability.md#upgrade-from-20)).

## Before you expose a server

[docs/api.md](docs/api.md) describes what is protected and what is not. In short:

- A token has scopes (`read`, `ingest`, `write`, `metrics`, `admin`); one written as in 2.1, without a
  name and scopes, can do everything. The API speaks plain HTTP only on a loopback address. On any other one it
  needs `--tls-cert` and `--tls-key`, or `--tls-self-signed`, or `--insecure-http` behind a reverse proxy that ends
  TLS ([docs/api.md](docs/api.md#https)).
- The files of the web console under `/ui/` are public and hold no data; its calls to the API need a token
  as any other. The token stays in the `sessionStorage` of the browser tab until the tab is closed, never in
  an address. The console loads nothing from other hosts, and its content security policy blocks them.
  `PATTERNSTUDIO_API_CONSOLE=false` turns it off.
- `scripts/console_demo.py` has a public token: it is for looking and for tests, on `127.0.0.1` only.
- Every Kafka listener of both compose files has TLS and a password, each client has a user of its own, and Kafka
  refuses what no permission allows. The metrics of the workers need a token in both. A worker serves its metrics on
  `127.0.0.1` unless `--metrics-host` says otherwise, and the compose files publish ports on `127.0.0.1` where they
  can. `docker-compose.runtime.yml` keeps its certificates and passwords in the directory `secrets`, each file
  readable only by the user of its service.
- To use a Kafka broker with TLS and SASL, give the password in an environment variable or a file, not on the
  command line: [docs/runtime.md](docs/runtime.md), "Connecting with TLS and SASL".
- Workers on machines without a broker (profile `worker` of `docker-compose.ha.yml`) log in as a user of their own,
  `worker-extra`, which may do only what the workers may do. Whoever may use Docker on one of those machines can read
  its password (`docker inspect`).
- Use Docker 28 or newer. With older releases, computers in the same network segment can reach ports that are published
  on `127.0.0.1`. The `init` of both compose files, and Kafka of the three machines, refuse an older engine when Compose passes its version in
  `PATTERNSTUDIO_DOCKER_ENGINE` ([What you need](docs/high-availability.md#what-you-need)); without it nothing checks.
- The API signs the records of the rules topic with an Ed25519 key, and workers started with `--rules-public-key`, as in
  both compose files, run only rules with a valid signature ([Signed rules](docs/high-availability.md#signed-rules)).
  A worker without the public key trusts the rules topic: whoever can write to it skips the checks of the API, and the
  start log says so. A signed record written again later, an older one for instance, is valid again; the `["meta"]`
  record of the config topic is not signed. The records of rules in the config topic are not signed either, so an API
  never signs a rule only because the config topic holds it: a rule that someone wrote there with the Kafka password of
  the APIs, without `rules-signing.key`, stays unsigned and runs on no worker with the public key, and the start log of the
  APIs names it in an error. The one exception is asked for by hand: `PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once`, for
  one start of one API in step 3 of the upgrade from 2.1, signs every rule and route of the config topic if no record
  of the rules topic, and no route, carries any signature; otherwise it signs nothing that way, and the start ends
  with code 2, so the setting cannot be left on after the upgrade. Remove it right after that start. That one start
  signs whatever the config topic holds at that moment, also a rule written there with the Kafka password of the APIs
  before or during the upgrade: compare `GET /v2/rules` with the copy of step 0 before the workers get the public key
  (step 5 of the guide).
- Whoever may use Docker on one of the three machines of `docker-compose.ha.yml` holds every secret of the cluster:
  `docker inspect` shows the environment of each container, and the one of Kafka holds the password of every Kafka user,
  the one of the API every API token and the Kafka password of the APIs. Give the group `docker` to nobody else.
- The URL, the headers and the signing secrets of each webhook are stored encrypted with AES-256-GCM, in the config topic
  and in the SQLite file, with the key of `PATTERNSTUDIO_API_SECRET_KEY_FILE` (one server without it: `FILE.key` next to
  the database). Whoever has the key file and the data has the secrets: keep the key out of the backups of the data. TLS
  and the permissions of Kafka protect the config topic too: in `docker-compose.ha.yml` only the brokers and the user of
  the APIs may read it, and, for its routes, the users of the workers and of the routers, which do not hold the secret
  key. The plain records that 2.1 wrote stay in the log until Kafka compacts them. Whoever can read the topic, or a copy of it, has the secrets
  that are not sealed. So an upgrade from 2.1 first starts only the APIs of 3.0, which write every webhook record again,
  sealed, then forces the compaction of the config topic (a short `segment.ms` and `min.compaction.lag.ms` while it runs)
  and waits until it is done; only then does it give the users of the routers and of the workers `Read` on the config
  topic (`init`) and start them ([Routers](docs/high-availability.md#routers)).
- Webhook deliveries are signed with HMAC-SHA256 and a time stamp ([Signed deliveries](docs/api.md#signed-deliveries)).
  A receiver that checks the signature, refuses a time stamp more than 300 s away and refuses a `match_id` it accepted
  before cannot be fooled by a captured request. Webhooks registered with 2.1 have no secret and are delivered unsigned
  until `POST /v2/webhooks/{id}/secret` gives them one. `http://` is refused beyond loopback unless
  `PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP=true`; then the alerts and header values travel unencrypted.
- The actions of CI are pinned by commit. Dependabot proposes updates once a week for four ecosystems: the actions,
  the base images of the Dockerfiles, the Python packages and the npm packages of the console. The images named in the
  compose files (Kafka) are pinned by digest and updated by hand.
- `docker-compose.ha.yml` gives each kind of client its own user and only the permissions that it needs
  ([Permissions](docs/runtime.md#permissions)). The env file of each machine holds the passwords; the guide installs it
  with mode 600.
