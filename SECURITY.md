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
| 2.1.x | yes |
| 2.0.x | no: update to 2.1 ([Upgrade from 2.0](docs/high-availability.md#upgrade-from-20)) |
| 1.x | no |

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
- The metrics of the workers, the Kafka broker of the compose file and the whole v1 stack have no
  authentication. A worker serves its metrics on `127.0.0.1` unless `--metrics-host` says otherwise, and the
  compose files publish ports on `127.0.0.1` where they can. Keep all of it on a private network.
- To use a Kafka broker with TLS and SASL, give the password in an environment variable or a file, not on the
  command line: [docs/runtime.md](docs/runtime.md), "Connecting with TLS and SASL".
- `docker-compose.cluster.yml` opens Kafka to other machines with TLS and one password for all of them. Whoever has
  it can read and write every topic, rules and state included. Whoever may use Docker on one of those machines can
  read it (`docker inspect`).
- Use Docker 28 or newer. With older releases, computers in the same network segment can reach ports that are published
  on `127.0.0.1`, such as the Kafka port without a password.
- The Kafka workers trust the rules topic: whoever can write to it skips the checks of the API.
- With `--config-topic` the config topic holds the rules and the webhooks, their secrets and headers included, without
  encryption. TLS and the permissions of Kafka protect it: in `docker-compose.ha.yml` only the brokers and the user of the
  APIs may read it. Whoever can read the topic, or a copy of it, has the secrets.
- Webhook deliveries are signed with HMAC-SHA256 and a time stamp ([Signed deliveries](docs/api.md#signed-deliveries)).
  A receiver that checks the signature, refuses a time stamp more than 300 s away and refuses a `match_id` it accepted
  before cannot be fooled by a captured request. Webhooks registered with 2.1 have no secret and are delivered unsigned
  until `POST /v2/webhooks/{id}/secret` gives them one. `http://` is refused beyond loopback unless
  `PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP=true`; then the alerts and header values travel unencrypted.
- `docker-compose.ha.yml` gives each kind of client its own user and only the permissions that it needs
  ([Permissions](docs/runtime.md#permissions)). The env file of each machine holds the passwords; the guide installs it
  with mode 600.
