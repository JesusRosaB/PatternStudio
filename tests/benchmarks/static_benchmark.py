import argparse
import csv
import json
import statistics
import threading
import time
import uuid
from datetime import datetime

import docker
import numpy as np
from kafka import KafkaConsumer, KafkaProducer


KAFKA_BROKER = "localhost:9092"
INPUT_TOPIC = "sensor-data"
OUTPUT_TOPIC = "detected-alerts"
FLINK_CONTAINER_NAME = "patternstudio-taskmanager-1"
WARMUP_EVENTS = 1000
COOLDOWN_TIME = 20


class StaticBenchmark:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            compression_type="lz4",
            batch_size=16384,
            linger_ms=10,
        )
        self.docker_client = docker.from_env()
        self.latencies = []
        self.cpu_stats = []
        self.mem_stats = []
        self.alerts_received = 0
        self.events_sent = 0
        self.is_running = False

    def discard_old_alerts(self):
        consumer = KafkaConsumer(
            OUTPUT_TOPIC,
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset="earliest",
            group_id=f"static-clean-{uuid.uuid4()}",
            consumer_timeout_ms=3000,
        )
        count = 0
        for _ in consumer:
            count += 1
        consumer.close()
        return count

    def monitor_docker_stats(self):
        container = self.docker_client.containers.get(FLINK_CONTAINER_NAME)
        while self.is_running:
            stats = container.stats(stream=False)
            cpu_delta = stats["cpu_stats"]["cpu_usage"]["total_usage"] - stats["precpu_stats"]["cpu_usage"]["total_usage"]
            system_delta = stats["cpu_stats"]["system_cpu_usage"] - stats["precpu_stats"]["system_cpu_usage"]

            cpu_percent = 0.0
            if system_delta > 0 and cpu_delta > 0:
                num_cpus = len(stats["cpu_stats"]["cpu_usage"].get("percpu_usage", [1]))
                cpu_percent = (cpu_delta / system_delta) * num_cpus * 100.0

            mem_usage = stats["memory_stats"].get("usage", 0) / (1024 * 1024)
            self.cpu_stats.append(cpu_percent)
            self.mem_stats.append(mem_usage)
            time.sleep(1)

    def listen_alerts(self):
        consumer = KafkaConsumer(
            OUTPUT_TOPIC,
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset="latest",
            group_id=f"static-bench-{uuid.uuid4()}",
            consumer_timeout_ms=10000,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        )
        start_listen = time.time()
        for msg in consumer:
            if time.time() - start_listen > 120:
                break
            payload = msg.value
            event = payload.get("event", {})
            if "timestamp" not in event:
                continue
            self.latencies.append((time.time() - event["timestamp"]) * 1000)
            self.alerts_received += 1
        consumer.close()

    def send_events(self, count, warmup=False):
        start = time.time()
        for i in range(count):
            event = {
                "sensor_id": f"sensor-{i % 100}",
                "value": 10 + (i % 50),
                "timestamp": time.time(),
                "type": "temp_reading",
            }
            self.producer.send(INPUT_TOPIC, event)
        self.producer.flush()
        duration = time.time() - start
        if not warmup:
            self.events_sent = count
        return duration

    def run(self, rules_count, output_csv):
        discarded = self.discard_old_alerts()
        print(f"Discarded old alerts: {discarded}")

        self.send_events(WARMUP_EVENTS, warmup=True)
        time.sleep(3)

        self.is_running = True
        t_stats = threading.Thread(target=self.monitor_docker_stats, daemon=True)
        t_cons = threading.Thread(target=self.listen_alerts, daemon=True)
        t_stats.start()
        time.sleep(1)
        t_cons.start()
        time.sleep(1)

        duration = self.send_events(10000, warmup=False)
        time.sleep(COOLDOWN_TIME)
        self.is_running = False
        t_stats.join(timeout=5)
        t_cons.join(timeout=5)

        row = {
            "timestamp": datetime.now().isoformat(),
            "rules_count": rules_count,
            "events_sent": self.events_sent,
            "alerts_received": self.alerts_received,
            "duration_sec": duration,
            "throughput_events_sec": self.events_sent / duration if duration else 0,
            "match_ratio": self.alerts_received / self.events_sent if self.events_sent else 0,
            "latency_mean_ms": statistics.mean(self.latencies) if self.latencies else 0,
            "latency_p95_ms": np.percentile(self.latencies, 95) if self.latencies else 0,
            "latency_p99_ms": np.percentile(self.latencies, 99) if self.latencies else 0,
            "cpu_mean_percent": statistics.mean(self.cpu_stats) if self.cpu_stats else 0,
            "mem_mean_mb": statistics.mean(self.mem_stats) if self.mem_stats else 0,
        }

        with open(output_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(row.keys()))
            writer.writeheader()
            writer.writerow(row)

        print(json.dumps(row, indent=2))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rules", type=int, required=True)
    parser.add_argument("--output", default="tests/benchmarks/static_benchmark.csv")
    args = parser.parse_args()

    bench = StaticBenchmark()
    bench.run(args.rules, args.output)


if __name__ == "__main__":
    main()
