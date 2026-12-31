"""The broker restarts under workers that keep their state in a Kafka topic.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server and ``PATTERNSTUDIO_TEST_KAFKA_RESTART``
holds the command that restarts it, for example::

    PATTERNSTUDIO_TEST_KAFKA_RESTART="docker restart patternstudio-kafka-1"

The command must be about your own test broker: every client of it is cut off.

confluent-kafka 2.16.0 to 2.16.2 never return from the first save after a restart, whatever their
timeout says; 2.15.1 did the same now and then with three brokers. The state store leaves such a client behind
and makes a new one, so the test passes with all of them. The watchdog of the workers must find
nothing to do; ``PATTERNSTUDIO_TEST_WATCHDOG_S=0`` turns it off.
"""

from __future__ import annotations

import os
import shlex
import subprocess
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

RESTART = os.environ.get("PATTERNSTUDIO_TEST_KAFKA_RESTART", "")
if not RESTART:
    pytest.skip("PATTERNSTUDIO_TEST_KAFKA_RESTART is not set", allow_module_level=True)
ck = pytest.importorskip("confluent_kafka")

from test_hot_deploy import THREE, _Hot, _on, _rule
from test_kafka_time import _pair, _wait

WATCHDOG_S = os.environ.get("PATTERNSTUDIO_TEST_WATCHDOG_S", "30")
WITHIN_MS = 60_000  # longer than the outage, or the absences would be true
RESTARTS = 2


class _Supervised(_Hot):
    """Starts a worker again when it ended, like ``restart: unless-stopped``."""

    def __init__(self, tmp_path: Path) -> None:
        super().__init__(tmp_path)
        self.exits: list[int] = []
        self.done = threading.Event()
        self.watcher = threading.Thread(target=self._watch, daemon=True)

    def add_worker(self) -> subprocess.Popen[bytes]:
        proc = self.start(
            None,
            *("--snapshot-every-events", "200", "--snapshot-every-ms", "1000"),
            *("--watchdog-s", WATCHDOG_S),
        )
        self.workers.append(proc)
        return proc

    def _watch(self) -> None:
        while not self.done.wait(0.5):
            for proc in list(self.workers):
                if (code := proc.poll()) is not None:
                    self.exits.append(code)
                    self.workers.remove(proc)
                    self.add_worker()

    def saves(self) -> dict[int, float]:
        found = {}
        for proc in list(self.workers):
            if proc.poll() is None:
                found[proc.pid] = self.metrics(proc).get("state_saves", 0)
        return found


@pytest.fixture
def hot(tmp_path: Path) -> Iterator[_Supervised]:
    h = _Supervised(tmp_path)
    try:
        with h.api:
            yield h
    finally:
        h.load.stopping.set()
        h.done.set()
        if h.watcher.is_alive():
            h.watcher.join()
        h.close()


def test_the_workers_go_on_after_the_broker_restarted(hot: _Supervised) -> None:
    rules = {
        "each": _on("A"),
        "three": THREE,
        "pair": _pair(WITHIN_MS),
        "absent": _pair(WITHIN_MS, "not"),
    }
    for rule_id, pattern in rules.items():
        hot.request("POST", "", _rule(rule_id, pattern))
    hot.add_worker()
    hot.add_worker()
    hot.settled(2)
    hot.watcher.start()
    hot.load.start()
    time.sleep(8)
    for _ in range(RESTARTS):
        subprocess.run(shlex.split(RESTART), check=True, capture_output=True, timeout=120)
        before = hot.saves()

        def saving(before: dict[int, float] = before) -> bool:
            now = hot.saves()
            return len(now) == 2 and all(n > before.get(pid, 0) + 1 for pid, n in now.items())

        _wait(saving, "both workers to save again", 150)
        time.sleep(5)
    hot.finish(patience=180)
    print(f"  confluent-kafka {ck.__version__}: exits of workers: {hot.exits}")
    assert not hot.exits  # nor does it end workers that wait for the broker
