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
| 2.0.0.dev0 (pre-release) | yes |
| 1.x (Flink) | no |

## Before you expose a server

[docs/api.md](docs/api.md) describes what is protected and what is not. In short:

- The API has no TLS, and every token can do everything. Put a reverse proxy in front of it.
- Kafka, the metrics of the workers and the whole v1 stack have no authentication. Keep them on a private
  network; the compose files publish them on `127.0.0.1` where they can.
- The Kafka workers trust the rules topic: whoever can write to it skips the checks of the API.
