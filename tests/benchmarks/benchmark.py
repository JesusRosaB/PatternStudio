import time
import json
import uuid
import csv
import os
import threading
import statistics
import requests
import docker
from kafka import KafkaProducer, KafkaConsumer
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict
from datetime import datetime
import numpy as np

# ================= CONFIGURACIÓN =================
API_URL = "http://localhost:8000"
KAFKA_BROKER = "127.0.0.1:9092"
INPUT_TOPIC = "sensor-data"
OUTPUT_TOPIC = "detected-alerts"
FLINK_CONTAINER_NAME = "patternstudio-taskmanager-1"
RESULTS_FILE = os.getenv("BENCH_RESULTS_FILE", "benchmark_results_paper.csv")
RAW_DATA_FILE = os.getenv("BENCH_RAW_DATA_FILE", "benchmark_raw_data.json")
KAFKA_COMPRESSION = os.getenv("BENCH_KAFKA_COMPRESSION", "lz4")

# ESCENARIOS DE PRUEBA NORMALIZADOS
# Formato: (Num_Reglas, Num_Eventos_Total, Num_Repeticiones)
# CRÍTICO: Mismo número de eventos para comparación justa
BASE_EVENTS = 10000  # Fijo para todos los escenarios

DEFAULT_SCENARIOS = [
    # Escalabilidad de Reglas (variamos reglas, eventos constantes)
    # Formato: (Num_Reglas, Num_Eventos_Total, Num_Repeticiones)
    (10, BASE_EVENTS, 1),    # Cambiado a 1 repetición por escenario
    (50, BASE_EVENTS, 1),
    (100, BASE_EVENTS, 1),
    (250, BASE_EVENTS, 1),
    (500, BASE_EVENTS, 1),
    (1000, BASE_EVENTS, 1),
    
    # Escalabilidad de Throughput (reglas fijas, variamos eventos)
    # (100, 5000, 1),
    # (100, 10000, 1),
    # (100, 20000, 1),
    # (100, 50000, 1),
]

if os.getenv("BENCH_SCENARIOS_JSON"):
    SCENARIOS = [tuple(item) for item in json.loads(os.getenv("BENCH_SCENARIOS_JSON"))]
else:
    SCENARIOS = DEFAULT_SCENARIOS

# Parámetros de estabilización
WARMUP_EVENTS = 1000  # Pre-calentamiento antes de cada test
STABILIZATION_TIME = 15  # Segundos después de inyectar reglas (aumentado)
COOLDOWN_TIME = 20  # Tiempo de drenado de cola (aumentado)
INTER_SCENARIO_WAIT = 30  # Tiempo entre escenarios (aumentado para limpiar bien)

class BenchmarkSuite:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            compression_type='lz4',  # Optimización
            batch_size=16384,
            linger_ms=10
        )
        self.docker_client = docker.from_env()
        
        # Métricas detalladas
        self.latencies = []
        self.timestamps_sent = []
        self.timestamps_received = []
        self.alerts_received = 0
        self.events_sent = 0
        self.is_running = False
        
        # Métricas de recursos
        self.cpu_stats = []
        self.mem_stats = []
        self.network_stats = []
        
        # Almacenamiento raw para análisis posteriores
        self.raw_results = []

    def clean_environment(self):
        """Borra todos los patrones existentes via API y limpia topics de Kafka"""
        print("🧹 Limpiando entorno...")
        
        # 1. Limpiar patrones del API
        try:
            r = requests.get(f"{API_URL}/patterns", timeout=10)
            patterns = r.json()
            for pid in patterns:
                requests.delete(f"{API_URL}/patterns/{pid}", timeout=10)
            print(f"   ✓ Eliminados {len(patterns)} patrones")
        except Exception as e:
            print(f"⚠️ Error limpiando patrones: {e}")
        
        # 2. Limpiar topic de salida (alertas antiguas)
        try:
            from kafka.admin import KafkaAdminClient, NewPartitions
            from kafka import TopicPartition
            
            # Consumir y descartar todas las alertas pendientes
            temp_consumer = KafkaConsumer(
                OUTPUT_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset='earliest',  # Desde el principio
                group_id=f'cleanup-{uuid.uuid4()}',
                consumer_timeout_ms=3000
            )
            
            count = 0
            for msg in temp_consumer:
                count += 1
            
            temp_consumer.close()
            print(f"   ✓ Descartadas {count} alertas antiguas del topic")
            
        except Exception as e:
            print(f"⚠️ Error limpiando topics: {e}")
        
        # 3. Esperar propagación
        time.sleep(5)
        print("   ✓ Entorno limpio")

    def inject_rules(self, n_rules):
        """Inyecta N reglas con variabilidad realista"""
        print(f"💉 Inyectando {n_rules} reglas...")
        
        # Variedad de condiciones para realismo
        operators = [">", "<", ">=", "<=", "=="]
        thresholds = [0, 5, 10, 50, 100]
        
        def create_rule(i):
            rule = {
                "name": f"bench-rule-{i}",
                "description": f"Load testing rule {i}",
                "severity": ["info", "warning", "critical"][i % 3],
                "window_type": "simple",
                "logic": {
                    "field": "value",
                    "operator": operators[i % len(operators)],
                    "value": thresholds[i % len(thresholds)]
                },
                "tags": ["benchmark", f"batch-{i//100}"]
            }
            try:
                requests.post(f"{API_URL}/patterns", json=rule, timeout=10)
            except Exception as e:
                print(f"⚠️ Error creando regla {i}: {e}")

        with ThreadPoolExecutor(max_workers=20) as executor:
            executor.map(create_rule, range(n_rules))
        
        print(f"✅ Reglas inyectadas. Esperando propagación...")
        time.sleep(STABILIZATION_TIME)

    def monitor_docker_stats(self):
        """Hilo para monitorear CPU, RAM y Red del contenedor Flink"""
        try:
            container = self.docker_client.containers.get(FLINK_CONTAINER_NAME)
            while self.is_running:
                stats = container.stats(stream=False)
                
                # CPU
                cpu_delta = stats['cpu_stats']['cpu_usage']['total_usage'] - \
                            stats['precpu_stats']['cpu_usage']['total_usage']
                system_delta = stats['cpu_stats']['system_cpu_usage'] - \
                               stats['precpu_stats']['system_cpu_usage']
                
                cpu_percent = 0.0
                if system_delta > 0 and cpu_delta > 0:
                    num_cpus = len(stats['cpu_stats']['cpu_usage'].get('percpu_usage', [1]))
                    cpu_percent = (cpu_delta / system_delta) * num_cpus * 100.0

                # Memoria
                mem_usage = stats['memory_stats'].get('usage', 0) / (1024 * 1024)  # MB
                mem_limit = stats['memory_stats'].get('limit', 1) / (1024 * 1024)
                mem_percent = (mem_usage / mem_limit * 100) if mem_limit > 0 else 0
                
                # Red (Bytes RX/TX)
                net_rx = sum(net['rx_bytes'] for net in stats.get('networks', {}).values())
                net_tx = sum(net['tx_bytes'] for net in stats.get('networks', {}).values())
                
                self.cpu_stats.append(cpu_percent)
                self.mem_stats.append(mem_usage)
                self.network_stats.append({'rx': net_rx, 'tx': net_tx})
                
                time.sleep(1)
        except Exception as e:
            print(f"⚠️ No se pudo monitorear Docker: {e}")

    def listen_alerts(self, expected_alerts, start_from_now=True):
        """Hilo consumidor para calcular latencia con timestamp preciso"""
        consumer = KafkaConsumer(
            OUTPUT_TOPIC,
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset='latest' if start_from_now else 'earliest',  # Importante: latest
            group_id=f'bench-group-{uuid.uuid4()}',  # Grupo único por test
            consumer_timeout_ms=10000,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        print("👂 Escuchando alertas (solo nuevas)...")
        start_listen = time.time()
        
        for msg in consumer:
            if not self.is_running and self.alerts_received >= expected_alerts:
                break
            
            # Timeout safety
            if time.time() - start_listen > 120:  # 2 minutos máximo
                print("⏱️ Timeout del consumidor alcanzado")
                break
                
            try:
                alert = msg.value
                
                # Latencia end-to-end
                ingest_time = alert['event']['timestamp']
                arrival_time = time.time()
                latency_ms = (arrival_time - ingest_time) * 1000
                
                self.latencies.append(latency_ms)
                self.timestamps_received.append(arrival_time)
                self.alerts_received += 1
                
                if self.alerts_received % 1000 == 0:
                    print(f"   Recibidas {self.alerts_received} alertas...")
                    
            except Exception as e:
                print(f"⚠️ Error procesando alerta: {e}")
        
        consumer.close()

    def run_load_test(self, num_events, warmup=False):
        """Envía eventos a Kafka con control de rate"""
        label = "WARMUP" if warmup else "CARGA"
        print(f"🔥 Enviando {num_events} eventos [{label}]...")
        
        start_time = time.time()
        sent_count = 0
        
        for i in range(num_events):
            event = {
                "sensor_id": f"sensor-{i % 100}",
                "value": 10 + (i % 50),  # Variabilidad: 10-59
                "timestamp": time.time(),
                "type": "temp_reading",
                "metadata": {"batch": i // 1000}
            }
            
            self.producer.send(INPUT_TOPIC, event)
            sent_count += 1
            
            if not warmup:
                self.timestamps_sent.append(event['timestamp'])
            
            # Progress bar cada 1000
            if sent_count % 1000 == 0:
                print(f"   Enviados {sent_count}/{num_events}...")
            
        self.producer.flush()
        end_time = time.time()
        duration = end_time - start_time
        
        if not warmup:
            self.events_sent = sent_count
        
        print(f"   ✓ {sent_count} eventos en {duration:.2f}s ({sent_count/duration:.0f} ev/s)")
        return duration

    def calculate_metrics(self, duration, n_rules):
        """Calcula métricas comprehensivas"""
        metrics = {
            'rules_count': n_rules,
            'events_sent': self.events_sent,
            'alerts_received': self.alerts_received,
            'duration_sec': duration,
            'throughput_events_sec': self.events_sent / duration if duration > 0 else 0,
        }
        
        # Latencias
        if self.latencies:
            metrics.update({
                'latency_min_ms': min(self.latencies),
                'latency_max_ms': max(self.latencies),
                'latency_mean_ms': statistics.mean(self.latencies),
                'latency_median_ms': statistics.median(self.latencies),
                'latency_stdev_ms': statistics.stdev(self.latencies) if len(self.latencies) > 1 else 0,
                'latency_p50_ms': np.percentile(self.latencies, 50),
                'latency_p90_ms': np.percentile(self.latencies, 90),
                'latency_p95_ms': np.percentile(self.latencies, 95),
                'latency_p99_ms': np.percentile(self.latencies, 99),
            })
        else:
            metrics.update({k: 0 for k in ['latency_min_ms', 'latency_max_ms', 'latency_mean_ms', 
                                            'latency_median_ms', 'latency_stdev_ms', 'latency_p50_ms',
                                            'latency_p90_ms', 'latency_p95_ms', 'latency_p99_ms']})
        
        # CPU y Memoria
        if self.cpu_stats:
            metrics.update({
                'cpu_mean_percent': statistics.mean(self.cpu_stats),
                'cpu_max_percent': max(self.cpu_stats),
                'cpu_stdev_percent': statistics.stdev(self.cpu_stats) if len(self.cpu_stats) > 1 else 0,
            })
        else:
            metrics.update({'cpu_mean_percent': 0, 'cpu_max_percent': 0, 'cpu_stdev_percent': 0})
            
        if self.mem_stats:
            metrics.update({
                'mem_mean_mb': statistics.mean(self.mem_stats),
                'mem_max_mb': max(self.mem_stats),
                'mem_stdev_mb': statistics.stdev(self.mem_stats) if len(self.mem_stats) > 1 else 0,
            })
        else:
            metrics.update({'mem_mean_mb': 0, 'mem_max_mb': 0, 'mem_stdev_mb': 0})
        
        # Tasa de procesamiento
        metrics['processing_rate'] = self.alerts_received / duration if duration > 0 else 0
        metrics['match_ratio'] = self.alerts_received / self.events_sent if self.events_sent > 0 else 0
        
        return metrics

    def execute(self):
        """Ejecuta suite completa de benchmarks"""
        print("="*70)
        print("🚀 INICIANDO BENCHMARK SUITE PARA PAPER Q1")
        print(f"📅 Timestamp: {datetime.now().isoformat()}")
        print(f"🎯 Escenarios: {len(SCENARIOS)}")
        print(f"📊 Eventos base: {BASE_EVENTS}")
        print("="*70)
        
        # Preparar CSV con headers extendidos
        headers = [
            "timestamp", "scenario_id", "repetition", "rules_count", "events_sent", 
            "alerts_received", "duration_sec", "throughput_events_sec", "processing_rate",
            "match_ratio", "latency_min_ms", "latency_max_ms", "latency_mean_ms", 
            "latency_median_ms", "latency_stdev_ms", "latency_p50_ms", "latency_p90_ms", 
            "latency_p95_ms", "latency_p99_ms", "cpu_mean_percent", "cpu_max_percent",
            "cpu_stdev_percent", "mem_mean_mb", "mem_max_mb", "mem_stdev_mb"
        ]
        
        with open(RESULTS_FILE, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=headers)
            writer.writeheader()

        scenario_id = 0
        for n_rules, n_events, repetitions in SCENARIOS:
            scenario_id += 1
            
            for rep in range(repetitions):
                print(f"\n{'='*70}")
                print(f"📋 ESCENARIO {scenario_id}/{len(SCENARIOS)} - Repetición {rep+1}/{repetitions}")
                print(f"   Reglas: {n_rules} | Eventos: {n_events}")
                print(f"{'='*70}")
                
                # 1. Reset completo
                self.clean_environment()
                self.latencies = []
                self.timestamps_sent = []
                self.timestamps_received = []
                self.cpu_stats = []
                self.mem_stats = []
                self.network_stats = []
                self.alerts_received = 0
                self.events_sent = 0
                self.is_running = False
                
                # 2. Configurar reglas
                self.inject_rules(n_rules)
                
                # 3. Warmup
                print("🔥 Iniciando warmup...")
                self.run_load_test(WARMUP_EVENTS, warmup=True)
                time.sleep(5)
                
                # 4. Iniciar monitores
                self.is_running = True
                t_docker = threading.Thread(target=self.monitor_docker_stats, daemon=True)
                
                # IMPORTANTE: Crear consumidor DESPUÉS de limpiar para solo leer mensajes nuevos
                t_consumer = threading.Thread(target=self.listen_alerts, args=(n_events * n_rules, True), daemon=True)
                
                t_docker.start()
                time.sleep(2)  # Docker stats primero
                t_consumer.start()
                time.sleep(2)  # Dar tiempo al consumidor a conectarse
                
                # 5. Ejecutar carga real
                print("🎯 Iniciando test de carga...")
                test_start = time.time()
                duration = self.run_load_test(n_events, warmup=False)
                
                # 6. Cooldown y drenado
                print(f"⏳ Esperando drenado de cola ({COOLDOWN_TIME}s)...")
                time.sleep(COOLDOWN_TIME)
                self.is_running = False
                
                t_docker.join(timeout=5)
                t_consumer.join(timeout=5)
                
                total_duration = time.time() - test_start
                
                # 7. Calcular métricas
                metrics = self.calculate_metrics(duration, n_rules)
                metrics.update({
                    'timestamp': datetime.now().isoformat(),
                    'scenario_id': scenario_id,
                    'repetition': rep + 1
                })
                
                # 8. Mostrar resultados
                print(f"\n📊 RESULTADOS:")
                print(f"   Throughput: {metrics['throughput_events_sec']:.2f} ev/s")
                print(f"   Latencia Media: {metrics['latency_mean_ms']:.2f} ms")
                print(f"   Latencia P95: {metrics['latency_p95_ms']:.2f} ms")
                print(f"   Latencia P99: {metrics['latency_p99_ms']:.2f} ms")
                print(f"   CPU Media: {metrics['cpu_mean_percent']:.2f}%")
                print(f"   RAM Media: {metrics['mem_mean_mb']:.2f} MB")
                print(f"   Alertas: {metrics['alerts_received']}/{metrics['events_sent']} ({metrics['match_ratio']*100:.1f}%)")
                
                # 9. Guardar
                with open(RESULTS_FILE, 'a', newline='') as f:
                    writer = csv.DictWriter(f, fieldnames=headers)
                    writer.writerow(metrics)
                
                self.raw_results.append({
                    **metrics,
                    'latencies_raw': self.latencies[:1000],  # Sample para no explotar JSON
                    'cpu_stats_raw': self.cpu_stats,
                    'mem_stats_raw': self.mem_stats
                })
                
                # 10. Espera inter-escenario
                if rep < repetitions - 1 or scenario_id < len(SCENARIOS):
                    print(f"⏸️ Esperando {INTER_SCENARIO_WAIT}s antes del siguiente test...")
                    time.sleep(INTER_SCENARIO_WAIT)

        # Guardar datos raw para análisis
        with open(RAW_DATA_FILE, 'w') as f:
            json.dump(self.raw_results, f, indent=2)

        print(f"\n{'='*70}")
        print("✅ BENCHMARK FINALIZADO")
        print(f"📁 Resultados: {RESULTS_FILE}")
        print(f"📁 Datos raw: {RAW_DATA_FILE}")
        print("="*70)
        
        self.producer.close()

if __name__ == "__main__":
    bench = BenchmarkSuite()
    bench.execute()
