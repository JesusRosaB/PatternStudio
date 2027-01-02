"""Events into the events topic of the cluster, as a producer without the API writes them.

    python /tools/traffic.py      # in the runtime image; BOOTSTRAP, RATE and PATTERNSTUDIO_KAFKA_*

Seven sensors, types a, b and c in turn, every tenth event hot (temp 90): the rules of
``rules_2_1.json`` alert on them. The key is that of the API, the partitioner ``consistent`` and
the stream header ``default``, as ``tests/integration/upgrade_tools.py`` sends. Prints what was
confirmed once a minute, and at the end (SIGTERM).
"""

import json
import os
import signal
import time
from typing import Any

from confluent_kafka import Producer

from patternstudio.api.kafka_backend import event_key
from patternstudio.runtime.kafka_config import connection_config

counts = {"sent": 0, "failed": 0}
stop: list[bool] = []


def _report(err: Any, _: Any) -> None:
    counts["failed" if err else "sent"] += 1


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: stop.append(True))
    rate = float(os.environ.get("RATE", "10"))
    producer = Producer(
        {
            **connection_config(),
            "bootstrap.servers": os.environ["BOOTSTRAP"],
            "acks": "all",
            "enable.idempotence": True,
            "partitioner": "consistent",
        }
    )
    i = int(time.time()) * 10  # a new run does not repeat the numbers of an old one
    every = max(1, int(rate * 60))
    while not stop:
        hot = i % 10 == 0
        event = {"sensor_id": f"s{i % 7}", "type": "abc"[i % 3], "temp": 90 if hot else 20 + i % 50}
        producer.produce(
            "patternstudio.events",
            key=event_key(event | {"n": i}, ["sensor_id"]),
            value=json.dumps(event | {"n": i}).encode(),
            headers=[("patternstudio-stream", b"default")],
            on_delivery=_report,
        )
        producer.poll(0)
        i += 1
        if i % every == 0:
            print(f"sent={counts['sent']} failed={counts['failed']}", flush=True)
        time.sleep(1 / rate)
    producer.flush(30)
    print(f"sent={counts['sent']} failed={counts['failed']} (stopped)", flush=True)


if __name__ == "__main__":
    main()
