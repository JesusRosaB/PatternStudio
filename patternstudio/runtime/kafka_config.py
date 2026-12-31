"""Connection options for the Kafka clients from the environment and a file.

The workers and the API connect with the same options, so both read them here
(:func:`connection_config`), from two places; the environment wins:

* a file of ``key=value`` lines with librdkafka property names, ``#`` starts a comment line::

      security.protocol=SASL_SSL
      sasl.mechanism=SCRAM-SHA-512
      sasl.username=patternstudio
      sasl.password=...

  named by ``--kafka-config-file`` or ``PATTERNSTUDIO_KAFKA_CONFIG_FILE``. It suits a mounted
  secret.
* ``PATTERNSTUDIO_KAFKA_<NAME>`` variables: the property name in upper case with ``_`` for ``.``,
  e.g. ``PATTERNSTUDIO_KAFKA_SASL_PASSWORD``. An empty variable is ignored, and so are those that
  Kubernetes adds for a Service.

Only options about the connection are accepted (``ALLOWED_PREFIXES``): the others belong to one
client (the worker has ``--consumer-config`` and similar) or would break the delivery guarantees.
Values may be secrets: no error message and no log line of this module holds one.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from typing import Any

ENV_PREFIX = "PATTERNSTUDIO_KAFKA_"
FILE_VARIABLE = "PATTERNSTUDIO_KAFKA_CONFIG_FILE"
ALLOWED_PREFIXES = (
    "api.version.",
    "broker.address.",
    "client.",
    "connections.",
    "enable.sasl.",
    "enable.ssl.",
    "https.",
    "metadata.",
    "reconnect.",
    "retry.",
    "sasl.",
    "security.",
    "socket.",
    "ssl.",
)

# Kubernetes describes each Service to the pods of its namespace in such variables; a Service called
# ``patternstudio-kafka`` gives them our prefix. No Kafka property has a name like these.
_KUBERNETES = re.compile(r".*_(SERVICE_HOST|SERVICE_PORT(_\w+)?|PORT(_\d+_(TCP|UDP|SCTP)(_\w+)?)?)")


def _allowed(name: str) -> bool:
    return name.startswith(ALLOWED_PREFIXES)


def connection_options(config: Mapping[str, Any]) -> dict[str, Any]:
    """The options of one client that are about the connection, for another client."""
    return {name: value for name, value in config.items() if _allowed(name)}


def _read_file(path: str) -> dict[str, str]:
    try:
        with open(path, encoding="utf-8-sig") as file:
            lines = file.read().splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        raise ValueError(f"the Kafka options file cannot be read ({type(exc).__name__})") from None
    out: dict[str, str] = {}
    for number, line in enumerate(lines, 1):
        text = line.strip()
        if not text or text.startswith("#"):
            continue
        name, sep, value = (part.strip() for part in text.partition("="))
        if not sep or not name:
            raise ValueError(f"line {number} of the Kafka options file is not key=value")
        if not _allowed(name):  # the name is not shown: the line may be a secret cut in two
            raise ValueError(f"line {number} of the Kafka options file is not a connection option")
        if name in out:
            raise ValueError(f"line {number} of the Kafka options file repeats an option")
        out[name] = value
    return out


def connection_config(
    file: str | None = None, env: Mapping[str, str] | None = None
) -> dict[str, str]:
    """The librdkafka properties of the file and the environment; ``ValueError`` if invalid."""
    env = os.environ if env is None else env
    path = file or env.get(FILE_VARIABLE, "").strip()
    out = _read_file(path) if path else {}
    for variable, value in env.items():
        if not variable.startswith(ENV_PREFIX) or variable == FILE_VARIABLE or not value.strip():
            continue
        if _KUBERNETES.fullmatch(variable):
            continue
        name = variable[len(ENV_PREFIX) :].lower().replace("_", ".")
        if not _allowed(name):
            raise ValueError(f"{variable} is not a Kafka connection option")
        out[name] = value.strip()
    return out


def principal(config: Mapping[str, Any]) -> str:
    """Whom the brokers see behind a client with these options, for messages about permissions."""
    name = config.get("sasl.username") or config.get("sasl.kerberos.principal")
    if name:
        return f"the user {str(name)!r}"
    if any(config.get(f"ssl.{what}") for what in ("certificate.location", "keystore.location")):
        return "the user of the client certificate"
    return "the user ANONYMOUS (no login is configured)"


def refused_config(exc: BaseException, *configs: Mapping[str, Any]) -> str | None:
    """Which options the Kafka client library refused; ``None`` if ``exc`` is not such an error.

    Only names are given. The text of the library quotes values, and a value can be a secret that
    was put in the wrong option.
    """
    if type(exc).__name__ != "KafkaException" or not exc.args:
        return None
    text_of = getattr(exc.args[0], "str", None)
    text = str(text_of()) if callable(text_of) else ""
    names = sorted({name for config in configs for name in config})
    said = [n for n in names if n in text]
    if not said and "SASL mechanism" in text:  # the library does not name this option
        said = [n for n in names if n.startswith("sasl.mechanism")]
    if not said:
        given = ", ".join(names) or "none"
        return f"the Kafka client refused its options; check these: {given}"
    hint = "; check that the file exists and can be read" if _names_a_file(said) else ""
    return f"the Kafka client refused the option {', '.join(said)}{hint}"


def _names_a_file(names: list[str]) -> bool:
    return any(name.endswith((".location", ".keytab")) for name in names)
