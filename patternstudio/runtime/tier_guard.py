"""One major version in each tier (design D9, R36): the client ids, and the look at a group.

**Client ids.** Every Kafka client of a worker or a router says ``patternstudio-worker/<version>``
as its ``client.id``, and every one of the API ``patternstudio-api/<version>`` (``<version>`` is
the version of the package). The command lines choose the tier once (:func:`use`) and the factories
of the clients (:func:`named`) put it into every configuration; a ``client.id`` given in the options
is replaced, because the other members of the group must be able to tell this one apart. Releases
before 3.0 gave none: their members show ``rdkafka``, the default of librdkafka.

**The look at a group.** :func:`foreign_members` lists the members of a consumer group whose
client id does not begin with a prefix: :func:`own_prefix` is the tier and the major version with
the dot, ``patternstudio-worker/3.``, so that ``patternstudio-worker/30.0`` is not taken for 3. A
3.0 worker does not join a group with such members, and a 3.0 API does not move a config topic of
format 1 while the webhooks group or the workers' group has them (:func:`older_members`).

Asking needs ``Describe`` on the group: a worker has it through ``Read`` on its group, an API
through ``Read`` on the groups ``patternstudio-api-`` and, since 3.0, ``Describe`` on
``patternstudio-worker`` (``deploy/ha/init.sh``). When the brokers do not answer, or refuse the
question, the look is not made: a warning says so and the start goes on, so that nothing blocks a
cluster with the ACLs of 2.1 or a first start. A group that does not exist yet has no members.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import patternstudio

logger = logging.getLogger(__name__)

WORKER = "patternstudio-worker/"
"""The tier of the workers and routers, as the beginning of their client ids."""
API = "patternstudio-api/"
"""The tier of the API instances."""
WORKER_GROUP = "patternstudio-worker"
"""The consumer group of the workers, as ``deploy/ha/init.sh`` and the compose files name it."""
WEBHOOKS_GROUP = "patternstudio-api-webhooks"
"""The consumer group of the API instances that deliver webhooks
(:data:`patternstudio.api.webhook_delivery.GROUP`)."""

Describe = Callable[[str], Sequence[str]]
"""Group name -> the client ids of its members (none if the group does not exist). Raises if the
brokers could not be asked."""

TRANSIENT = frozenset(
    {"COORDINATOR_NOT_AVAILABLE", "COORDINATOR_LOAD_IN_PROGRESS", "NOT_COORDINATOR", "_TIMED_OUT"}
)
"""Answers after which the question is asked again, until ``limit_s``."""
ASK_S = 10.0
"""The longest one question may take."""
LIMIT_S = 30.0
"""How long :func:`ask_foreign` tries, in all."""

_tier: str | None = None


def client_id(tier: str, version: str | None = None) -> str:
    """``tier`` with the version of the package (or ``version``)."""
    return f"{tier}{patternstudio.__version__ if version is None else version}"


def own_prefix(tier: str, version: str | None = None) -> str:
    """What the client ids of the same major version begin with: ``patternstudio-worker/3.``."""
    found = patternstudio.__version__ if version is None else version
    return f"{tier}{found.split('.', 1)[0]}."


def use(tier: str | None) -> None:
    """The tier of the clients that this process makes from now on (``None``: no client id)."""
    global _tier
    _tier = tier


def tier() -> str | None:
    return _tier


def named(conf: Mapping[str, Any]) -> dict[str, Any]:
    """``conf`` with the client id of this process's tier, if :func:`use` chose one."""
    if _tier is None:
        return dict(conf)
    return {**conf, "client.id": client_id(_tier)}


def foreign_members(describe: Describe, group: str, prefix: str) -> list[str]:
    """The client ids of the members of ``group`` that do not begin with ``prefix``, sorted (one
    entry per member). Raises what ``describe`` raises."""
    return sorted(str(found) for found in describe(group) if not str(found).startswith(prefix))


def error_name(exc: BaseException) -> str:
    """The name of the Kafka error in ``exc``, else the name of its type."""
    for arg in getattr(exc, "args", ()):
        name = getattr(arg, "name", None)
        if callable(name) and callable(getattr(arg, "code", None)):  # a KafkaError
            return str(name())
    return type(exc).__name__


def ask_foreign(
    describe: Describe,
    group: str,
    prefix: str,
    *,
    limit_s: float = LIMIT_S,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
) -> list[str] | None:
    """:func:`foreign_members`, asked again after a transient answer until ``limit_s``; ``None``
    (and a warning) if the brokers did not tell."""
    deadline = monotonic() + limit_s
    while True:
        try:
            return foreign_members(describe, group, prefix)
        except Exception as exc:  # noqa: BLE001 - any error: the look is not made
            why = error_name(exc)
            if why in TRANSIENT and monotonic() < deadline:
                sleep(1.0)
                continue
            logger.warning(
                "the members of group %r could not be asked (%s): this process cannot tell "
                "whether instances of another major version are in it. Stop every older one "
                'before the new ones start (docs/high-availability.md, "Upgrade from 2.1")',
                group,
                why,
            )
            return None


def describe_group(bootstrap: str, config: Mapping[str, Any], timeout_s: float = ASK_S) -> Describe:
    """:data:`Describe` with an admin client of the connection options of ``config``."""

    def describe(group: str) -> list[str]:
        from patternstudio.runtime.kafka import admin_client

        admin = admin_client(bootstrap, config)
        [future] = admin.describe_consumer_groups([group], request_timeout=timeout_s).values()
        found = future.result(timeout_s + 1)
        return [str(member.client_id) for member in found.members]

    return describe


def refusal(group: str, foreign: Sequence[str], what: str) -> str:
    """The text of a start that is refused because ``group`` has ``foreign`` members."""
    counted: dict[str, int] = {}
    for name in foreign:
        counted[name] = counted.get(name, 0) + 1
    listed = ", ".join(f"{n} (x{c})" if c > 1 else n for n, c in sorted(counted.items()))
    return (
        f"group {group!r} has {len(foreign)} member(s) of another version: {listed}. {what} "
        "(releases before 3.0 show 'rdkafka'). A member that was killed stays in the group for "
        "its session timeout"
    )


def api_tiers() -> list[tuple[str, str]]:
    """What a 3.0 API looks at before it moves a config topic of format 1: the webhooks group,
    where the instances of 2.1 are, and the workers' group, whose members would get rules that
    they do not read."""
    return [(WEBHOOKS_GROUP, own_prefix(API)), (WORKER_GROUP, own_prefix(WORKER))]


def older_members(
    describe: Describe,
    groups: Sequence[tuple[str, str]],
    **options: Any,
) -> list[str]:
    """``group: client id`` of each member of another major version in each of ``groups``
    (``(group, prefix)``); groups that could not be asked are left out, with a warning."""
    out: list[str] = []
    for group, prefix in groups:
        found = ask_foreign(describe, group, prefix, **options)
        out += [f"{group}: {name}" for name in found or ()]
    return out
