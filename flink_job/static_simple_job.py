import json
import os
import sys
import time
import traceback

from pyflink.common import Types, SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.datastream.functions import ProcessFunction


class StaticSimpleRuleEngine(ProcessFunction):
    """
    Baseline estático para las reglas simples del benchmark del paper.
    Carga un conjunto fijo de reglas desde disco y evita el coste de
    broadcast state y reconfiguración dinámica durante la ejecución.
    """

    def __init__(self, rules_path):
        super().__init__()
        self.rules_path = rules_path
        self.rules = []

    def open(self, runtime_context):
        with open(self.rules_path, 'r', encoding='utf-8') as f:
            data = json.load(f)

        if isinstance(data, dict):
            data = list(data.values())

        self.rules = [
            rule for rule in data
            if rule.get('enabled', True) and rule.get('window_type') == 'simple'
        ]
        print(f"✅ StaticSimpleRuleEngine cargó {len(self.rules)} reglas simples")

    def process_element(self, event_json, ctx):
        try:
            event = json.loads(event_json)
            for rule in self.rules:
                logic = rule.get('logic', {})
                field = logic.get('field')
                operator = logic.get('operator')
                target = logic.get('value')
                if field is None or operator is None:
                    continue

                value = event.get(field)
                if value is None:
                    continue

                if self._compare(value, operator, target):
                    yield json.dumps(self._create_alert(rule, event))
        except Exception as e:
            print(f"❌ Error en baseline estático: {e}")
            traceback.print_exc()

    def _compare(self, value, operator, target):
        try:
            left = float(value)
            right = float(target)
            if operator == '>':
                return left > right
            if operator == '<':
                return left < right
            if operator == '>=':
                return left >= right
            if operator == '<=':
                return left <= right
            if operator == '==':
                return abs(left - right) < 1e-9
            if operator == '!=':
                return abs(left - right) >= 1e-9
        except (ValueError, TypeError):
            left = str(value)
            right = str(target)
            if operator == '==':
                return left == right
            if operator == '!=':
                return left != right
        return False

    def _create_alert(self, rule, event):
        return {
            'alert_id': f"{rule['id']}-{int(time.time() * 1000)}",
            'rule_id': rule['id'],
            'rule_name': rule['name'],
            'severity': rule.get('severity', 'info'),
            'window_type': 'simple',
            'timestamp': int(time.time() * 1000),
            'event': event,
            'triggered': True
        }


def run():
    print("🚀 Iniciando Static Simple CEP Baseline...")

    env = StreamExecutionEnvironment.get_execution_environment()
    job_parallelism = int(os.getenv('JOB_PARALLELISM', '1'))
    event_topic = os.getenv('SENSOR_TOPIC', 'sensor-data')
    alert_topic = os.getenv('ALERT_TOPIC', 'detected-alerts')
    kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
    kafka_group_id = os.getenv('KAFKA_GROUP_ID', 'flink-static-simple-baseline')
    rules_path = os.getenv('STATIC_RULES_FILE', '/opt/flink/static_rules.json')

    env.set_parallelism(job_parallelism)

    kafka_props = {
        'bootstrap.servers': kafka_bootstrap,
        'group.id': kafka_group_id
    }

    event_source = FlinkKafkaConsumer(
        event_topic,
        SimpleStringSchema(),
        properties=kafka_props
    )

    event_stream = env.add_source(event_source)
    alert_stream = event_stream.process(StaticSimpleRuleEngine(rules_path), output_type=Types.STRING())

    alert_sink = FlinkKafkaProducer(
        alert_topic,
        SimpleStringSchema(),
        producer_config={'bootstrap.servers': kafka_bootstrap}
    )

    alert_stream.add_sink(alert_sink)

    print("✅ Baseline estático configurado, ejecutando...")
    env.execute("Static Simple CEP Baseline")


if __name__ == '__main__':
    try:
        run()
    except Exception as e:
        print(f"❌ Error fatal en baseline estático: {e}")
        traceback.print_exc()
        sys.exit(1)
