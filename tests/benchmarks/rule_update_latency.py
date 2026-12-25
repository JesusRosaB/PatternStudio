import argparse
import json
import threading
import time
import uuid
from pathlib import Path

import requests
from kafka import KafkaConsumer, KafkaProducer


def build_rule(rule_name, threshold):
    return {
        "name": rule_name,
        "description": "Rule-update latency probe",
        "severity": "warning",
        "window_type": "simple",
        "logic": {
            "field": "value",
            "operator": ">",
            "value": threshold
        },
        "tags": ["benchmark", "update-latency"]
    }


def consume_first_matching_alert(broker, topic, rule_name, start_event, result):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=broker,
        auto_offset_reset="latest",
        group_id=f"update-latency-{uuid.uuid4()}",
        consumer_timeout_ms=60000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )
    try:
        for msg in consumer:
            payload = msg.value
            if payload.get("rule_name") != rule_name:
                continue
            event = payload.get("event", {})
            if event.get("probe_id") != start_event["probe_id"]:
                continue
            result["alert_received_at"] = time.time()
            result["alert_payload"] = payload
            return
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description="Mide la latencia entre un UPSERT de regla y la primera alerta observada.")
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--input-topic", default="sensor-data")
    parser.add_argument("--output-topic", default="detected-alerts")
    parser.add_argument("--threshold", type=float, default=10.0)
    parser.add_argument("--event-value", type=float, default=99.0)
    parser.add_argument("--repetitions", type=int, default=10)
    parser.add_argument("--interval-ms", type=int, default=200)
    parser.add_argument("--output", type=Path, default=Path("tests/benchmarks/rule_update_latency_result.json"))
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    rule_name = f"rule-update-latency-{uuid.uuid4().hex[:8]}"
    probe_event = {
        "sensor_id": "latency-probe",
        "probe_id": uuid.uuid4().hex,
        "type": "temp_reading",
        "value": args.event_value,
        "timestamp": time.time()
    }
    result = {
        "rule_name": rule_name,
        "threshold": args.threshold,
        "event_value": args.event_value
    }

    consumer_thread = threading.Thread(
        target=consume_first_matching_alert,
        args=(args.broker, args.output_topic, rule_name, probe_event, result),
        daemon=True
    )
    consumer_thread.start()
    time.sleep(2)

    rule = build_rule(rule_name, args.threshold)
    upsert_started = time.time()
    response = requests.post(f"{args.api_url}/patterns", json=rule, timeout=30)
    response.raise_for_status()
    result["rule_created_at"] = upsert_started
    result["rule_id"] = response.json()["id"]

    time.sleep(1)
    first_send_at = None
    for _ in range(args.repetitions):
        event = probe_event.copy()
        event["timestamp"] = time.time()
        if first_send_at is None:
            first_send_at = event["timestamp"]
        producer.send(args.input_topic, event)
        producer.flush()
        time.sleep(args.interval_ms / 1000.0)
    result["event_sent_at"] = first_send_at

    consumer_thread.join(timeout=65)

    if "alert_received_at" in result:
        result["control_to_alert_ms"] = (result["alert_received_at"] - result["rule_created_at"]) * 1000
        result["event_to_alert_ms"] = (result["alert_received_at"] - result["event_sent_at"]) * 1000
    else:
        result["control_to_alert_ms"] = None
        result["event_to_alert_ms"] = None

    requests.delete(f"{args.api_url}/patterns/{result['rule_id']}", timeout=15)
    args.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
