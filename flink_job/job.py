import json
import os
import sys
import time
import math
import statistics
import traceback
import re
from collections import defaultdict
from pyflink.common import Types, SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.datastream.functions import KeyedBroadcastProcessFunction
from pyflink.datastream.state import MapStateDescriptor

class EnhancedPatternEngine(KeyedBroadcastProcessFunction):
    """
    Motor CEP mejorado con soporte para:
    - Operadores avanzados (percentiles, rate, delta)
    - Mejor manejo de ventanas y sesiones
    - Lógica combinada optimizada
    - Validación robusta
    """
    
    def __init__(self, rule_state_desc):
        super(EnhancedPatternEngine, self).__init__()
        self.rule_state_desc = rule_state_desc
        
        # Descriptores de estado
        self.buffer_desc = MapStateDescriptor(
            "event-buffer",
            Types.STRING(),
            Types.LIST(Types.TUPLE([Types.LONG(), Types.STRING()]))
        )
        
        self.session_timer_desc = MapStateDescriptor(
            "session-timer",
            Types.STRING(),
            Types.LONG()
        )
        
        self.sequence_state_desc = MapStateDescriptor(
            "sequence-state",
            Types.STRING(),
            Types.STRING()
        )
        
        self.buffer_state = None
        self.session_state = None
        self.sequence_state = None

    def open(self, runtime_context):
        """Inicializa estados"""
        self.buffer_state = runtime_context.get_map_state(self.buffer_desc)
        self.session_state = runtime_context.get_map_state(self.session_timer_desc)
        self.sequence_state = runtime_context.get_map_state(self.sequence_state_desc)

    def process_broadcast_element(self, rule_json, ctx):
        """Procesa actualizaciones de reglas"""
        try:
            rule = json.loads(rule_json)
            broadcast_state = ctx.get_broadcast_state(self.rule_state_desc)
            
            action = rule.get('action', 'UPSERT')
            rule_id = rule.get('id')
            
            if action == 'DELETE':
                broadcast_state.remove(rule_id)
                print(f"🗑️ Regla ELIMINADA: {rule_id}")
                
                # Limpiar estados asociados
                self._cleanup_rule_state(rule_id)
            
            else:  # UPSERT
                broadcast_state.put(rule_id, rule_json)
                print(f"📝 Regla ACTUALIZADA: {rule_id} - {rule.get('name', 'Sin nombre')}")
        
        except Exception as e:
            print(f"❌ Error procesando regla broadcast: {e}")
            traceback.print_exc()

    def process_element(self, event_json, ctx):
        """Procesa cada evento contra todas las reglas activas"""
        try:
            event = json.loads(event_json)
            current_ts = int(event.get('timestamp', time.time()) * 1000)
            
            # Obtener reglas activas
            broadcast_state = ctx.get_broadcast_state(self.rule_state_desc)
            
            for rule_id, rule_str in broadcast_state.items():
                rule = json.loads(rule_str)
                
                # Solo evaluar reglas habilitadas
                if not rule.get('enabled', True):
                    continue
                
                window_type = rule.get('window_type', 'simple')
                
                try:
                    result = self._evaluate_pattern(event, rule, current_ts)
                    
                    if result:
                        alert = self._create_alert(rule, event, result, current_ts)
                        yield json.dumps(alert)
                
                except Exception as e:
                    print(f"⚠️ Error evaluando regla {rule_id}: {e}")
        
        except Exception as e:
            print(f"❌ Error procesando evento: {e}")
            traceback.print_exc()

    def _evaluate_pattern(self, event, rule, current_ts):
        """Evalúa un patrón según su tipo"""
        window_type = rule.get('window_type')
        logic = rule.get('logic', {})
        
        if window_type == 'simple':
            return self._eval_simple(event, logic)
        
        elif window_type == 'tumbling':
            return self._eval_tumbling(event, rule, current_ts)
        
        elif window_type == 'sliding':
            return self._eval_sliding(event, rule, current_ts)
        
        elif window_type == 'session':
            return self._eval_session(event, rule, current_ts)
        
        elif window_type == 'join':
            return self._eval_join(event, rule, current_ts)
        
        elif window_type == 'sequence':
            return self._eval_sequence(event, rule, current_ts)
        
        return False

    # ==========================================
    # EVALUADORES POR TIPO
    # ==========================================
    
    def _eval_simple(self, event, logic):
        """Evalúa condición simple o lógica combinada"""
        # Detectar si es lógica combinada
        if 'type' in logic and logic['type'] in ['AND', 'OR', 'NOT']:
            return self._eval_complex_logic(event, logic)
        
        # Condición simple
        field = logic.get('field')
        if not field:
            return False
        
        event_value = event.get(field)
        if event_value is None:
            return False
        
        operator = logic.get('operator')
        target_value = logic.get('value')
        
        return self._compare(event_value, operator, target_value)

    def _eval_complex_logic(self, event, logic):
        """Evalúa lógica combinada (AND/OR/NOT)"""
        logic_type = logic.get('type')
        conditions = logic.get('conditions', [])
        
        if logic_type == 'AND':
            return all(self._eval_simple(event, cond) for cond in conditions)
        
        elif logic_type == 'OR':
            return any(self._eval_simple(event, cond) for cond in conditions)
        
        elif logic_type == 'NOT':
            if conditions:
                return not self._eval_simple(event, conditions[0])
        
        return False

    def _eval_tumbling(self, event, rule, current_ts):
        """Evalúa ventana tumbling (fija)"""
        logic = rule['logic']
        field = logic['field']
        window_ms = logic['window_seconds'] * 1000
        
        # Calcular bucket de tiempo
        bucket_start = current_ts - (current_ts % window_ms)
        key = f"{rule['id']}:tumb:{field}:{bucket_start}"
        
        # Obtener historial del bucket
        history = self.buffer_state.get(key) or []
        
        # Agregar evento actual
        value = event.get(field)
        if value is not None:
            history.append((current_ts, str(value)))
            self.buffer_state.put(key, history)
        
        # Evaluar agregación
        return self._eval_aggregation(history, logic)

    def _eval_sliding(self, event, rule, current_ts):
        """Evalúa ventana sliding (deslizante)"""
        logic = rule['logic']
        field = logic['field']
        window_ms = logic['window_seconds'] * 1000
        
        key = f"{rule['id']}:slide:{field}"
        
        # Obtener historial
        history = self.buffer_state.get(key) or []
        
        # Agregar evento actual
        value = event.get(field)
        if value is not None:
            history.append((current_ts, str(value)))
        
        # Filtrar por ventana temporal
        cutoff = current_ts - window_ms
        history = [(ts, val) for ts, val in history if ts > cutoff]
        
        # Guardar historial filtrado
        self.buffer_state.put(key, history)
        
        # Evaluar agregación
        return self._eval_aggregation(history, logic)

    def _eval_session(self, event, rule, current_ts):
        """Evalúa ventana de sesión (con gap de inactividad)"""
        logic = rule['logic']
        field = logic['field']
        gap_ms = logic['session_gap_seconds'] * 1000
        
        key_timer = f"{rule['id']}:sess:timer"
        key_data = f"{rule['id']}:sess:data"
        
        # Verificar última actividad
        last_ts = self.session_state.get(key_timer) or 0
        history = self.buffer_state.get(key_data) or []
        
        # Si pasó el gap, reiniciar sesión
        if current_ts - last_ts > gap_ms and last_ts > 0:
            history = []
        
        # Agregar evento actual
        value = event.get(field)
        if value is not None:
            history.append((current_ts, str(value)))
        
        # Actualizar estados
        self.session_state.put(key_timer, current_ts)
        self.buffer_state.put(key_data, history)
        
        # Evaluar agregación
        return self._eval_aggregation(history, logic)

    def _eval_join(self, event, rule, current_ts):
        """Evalúa unión entre eventos (interval join)"""
        logic = rule['logic']
        join_key = logic['join_key_field']
        target_type = logic['target_event_type']
        within_ms = logic['within_ms']
        
        # Obtener valor de la clave
        key_value = event.get(join_key)
        if not key_value:
            return False
        
        # Buffer de eventos por clave
        buffer_key = f"{rule['id']}:join:{key_value}"
        buffer = self.buffer_state.get(buffer_key) or []
        
        # Limpiar eventos antiguos
        cutoff = current_ts - within_ms
        buffer = [(ts, ev) for ts, ev in buffer if ts > cutoff]
        
        # Agregar evento actual
        buffer.append((current_ts, json.dumps(event)))
        self.buffer_state.put(buffer_key, buffer)
        
        # Buscar coincidencia
        current_type = event.get('type', event.get('event_type', ''))
        
        for ts, ev_str in buffer:
            other_event = json.loads(ev_str)
            other_type = other_event.get('type', other_event.get('event_type', ''))
            
            # Si encontramos el tipo objetivo y no es el mismo evento
            if other_type == target_type and current_type != target_type:
                
                # Verificar condición opcional
                optional_cond = logic.get('optional_condition')
                if optional_cond:
                    if not self._eval_simple(other_event, optional_cond):
                        continue
                
                return {
                    'matched_event': other_event,
                    'current_event': event,
                    'time_diff_ms': abs(current_ts - ts)
                }
        
        return False

    def _eval_sequence(self, event, rule, current_ts):
        """Evalúa secuencia de eventos"""
        logic = rule['logic']
        steps = logic['steps']
        within_ms = logic['within_seconds'] * 1000
        
        seq_key = f"{rule['id']}:seq"
        
        # Obtener estado de secuencia
        seq_data = self.sequence_state.get(seq_key)
        
        if seq_data:
            seq = json.loads(seq_data)
        else:
            seq = {'current_step': 0, 'start_ts': None, 'events': []}
        
        # Verificar timeout
        if seq['start_ts'] and (current_ts - seq['start_ts']) > within_ms:
            # Resetear secuencia
            seq = {'current_step': 0, 'start_ts': None, 'events': []}
        
        # Obtener paso actual
        current_step = seq['current_step']
        
        if current_step >= len(steps):
            # Secuencia ya completada, resetear
            seq = {'current_step': 0, 'start_ts': None, 'events': []}
            current_step = 0
        
        step = steps[current_step]
        
        # Evaluar paso actual
        if self._eval_simple(event, step):
            # Paso cumplido
            seq['events'].append(event.copy())
            seq['current_step'] += 1
            
            if seq['start_ts'] is None:
                seq['start_ts'] = current_ts
            
            # Guardar estado
            self.sequence_state.put(seq_key, json.dumps(seq))
            
            # Verificar si completamos la secuencia
            if seq['current_step'] >= len(steps):
                # ¡Secuencia completa!
                result = {
                    'sequence_events': seq['events'],
                    'duration_ms': current_ts - seq['start_ts']
                }
                
                # Resetear para la próxima
                self.sequence_state.remove(seq_key)
                
                return result
        
        return False

    # ==========================================
    # AGREGACIONES
    # ==========================================
    
    def _eval_aggregation(self, history, logic):
        """Evalúa agregación sobre historial"""
        if not history:
            return False
        
        try:
            # Extraer valores numéricos
            values = []
            for ts, val_str in history:
                try:
                    values.append(float(val_str))
                except (ValueError, TypeError):
                    pass
            
            if not values:
                return False
            
            aggregator = logic['aggregator']
            operator = logic['operator']
            target = logic['value']
            
            # Calcular agregación
            result = self._calculate_aggregation(values, aggregator, history)
            
            # Comparar
            return self._compare(result, operator, target)
        
        except Exception as e:
            print(f"⚠️ Error en agregación: {e}")
            return False

    def _calculate_aggregation(self, values, aggregator, history=None):
        """Calcula el valor agregado"""
        if aggregator == 'avg':
            return statistics.mean(values)
        
        elif aggregator == 'sum':
            return sum(values)
        
        elif aggregator == 'max':
            return max(values)
        
        elif aggregator == 'min':
            return min(values)
        
        elif aggregator == 'count':
            return len(values)
        
        elif aggregator == 'stddev':
            return statistics.stdev(values) if len(values) > 1 else 0
        
        elif aggregator == 'variance':
            return statistics.variance(values) if len(values) > 1 else 0
        
        elif aggregator == 'p50':
            return statistics.median(values)
        
        elif aggregator == 'p90':
            return self._percentile(values, 90)
        
        elif aggregator == 'p95':
            return self._percentile(values, 95)
        
        elif aggregator == 'p99':
            return self._percentile(values, 99)
        
        elif aggregator == 'rate':
            # Eventos por segundo
            if history and len(history) > 1:
                time_span = (history[-1][0] - history[0][0]) / 1000.0  # En segundos
                if time_span > 0:
                    return len(values) / time_span
            return 0
        
        elif aggregator == 'delta':
            # Diferencia entre primero y último
            if len(values) >= 2:
                return values[-1] - values[0]
            return 0
        
        return 0

    def _percentile(self, values, p):
        """Calcula percentil"""
        if not values:
            return 0
        
        sorted_vals = sorted(values)
        k = (len(sorted_vals) - 1) * (p / 100.0)
        f = math.floor(k)
        c = math.ceil(k)
        
        if f == c:
            return sorted_vals[int(k)]
        
        d0 = sorted_vals[int(f)] * (c - k)
        d1 = sorted_vals[int(c)] * (k - f)
        
        return d0 + d1

    # ==========================================
    # COMPARADORES
    # ==========================================
    
    def _compare(self, value, operator, target):
        """Compara valores con operador"""
        try:
            # Intentar comparación numérica
            if operator in ['>', '<', '>=', '<=', '==', '!=']:
                a = float(value)
                b = float(target)
                
                if operator == '>':
                    return a > b
                elif operator == '<':
                    return a < b
                elif operator == '>=':
                    return a >= b
                elif operator == '<=':
                    return a <= b
                elif operator == '==':
                    return abs(a - b) < 1e-9  # Tolerancia para floats
                elif operator == '!=':
                    return abs(a - b) >= 1e-9
            
            elif operator == 'between':
                if isinstance(target, list) and len(target) == 2:
                    a = float(value)
                    return target[0] <= a <= target[1]
            
            # Operadores de string
            value_str = str(value)
            target_str = str(target)
            
            if operator == '==':
                return value_str == target_str
            
            elif operator == '!=':
                return value_str != target_str
            
            elif operator == 'regex':
                return bool(re.search(target_str, value_str))
            
            elif operator == 'in':
                if isinstance(target, list):
                    return value_str in [str(x) for x in target]
                return value_str in target_str
            
            elif operator == 'contains':
                return target_str in value_str
            
            elif operator == 'starts_with':
                return value_str.startswith(target_str)
            
            elif operator == 'ends_with':
                return value_str.endswith(target_str)
        
        except (ValueError, TypeError) as e:
            # Fallback a comparación de strings
            if operator == '==':
                return str(value) == str(target)
            elif operator == '!=':
                return str(value) != str(target)
        
        return False

    # ==========================================
    # UTILIDADES
    # ==========================================
    
    def _create_alert(self, rule, event, result, timestamp):
        """Crea alerta formateada"""
        alert = {
            'alert_id': f"{rule['id']}-{int(time.time()*1000)}",
            'rule_id': rule['id'],
            'rule_name': rule['name'],
            'severity': rule.get('severity', 'info'),
            'window_type': rule.get('window_type'),
            'timestamp': timestamp,
            'event': event.copy()
        }
        
        # Agregar detalles específicos del resultado
        if isinstance(result, dict):
            alert['details'] = result
        else:
            alert['triggered'] = True
        
        return alert

    def _cleanup_rule_state(self, rule_id):
        """Limpia estados de una regla eliminada"""
        # Nota: En producción, esto debería ser más exhaustivo
        # Por ahora, dejamos que los estados expiren naturalmente
        pass

def run():
    """Ejecuta el job de Flink"""
    print("🚀 Iniciando Flink CEP Enhanced Engine...")
    
    # Configuración del entorno
    env = StreamExecutionEnvironment.get_execution_environment()
    job_parallelism = int(os.getenv('JOB_PARALLELISM', '1'))
    event_topic = os.getenv('SENSOR_TOPIC', 'sensor-data')
    rule_topic = os.getenv('RULES_TOPIC', 'rules-control')
    alert_topic = os.getenv('ALERT_TOPIC', 'detected-alerts')
    kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
    kafka_group_id = os.getenv('KAFKA_GROUP_ID', 'flink-cep-engine-v4')
    key_by_field = os.getenv('KEY_BY_FIELD', 'sensor_id')

    env.set_parallelism(job_parallelism)
    
    kafka_props = {
        'bootstrap.servers': kafka_bootstrap,
        'group.id': kafka_group_id
    }
    
    # Fuentes de datos
    event_source = FlinkKafkaConsumer(
        event_topic,
        SimpleStringSchema(),
        properties=kafka_props
    )
    
    rule_source = FlinkKafkaConsumer(
        rule_topic,
        SimpleStringSchema(),
        properties=kafka_props
    )
    
    # Streams
    event_stream = env.add_source(event_source)
    rule_stream = env.add_source(rule_source)
    
    # Broadcast de reglas
    rule_descriptor = MapStateDescriptor(
        "rules-broadcast",
        Types.STRING(),
        Types.STRING()
    )
    
    broadcast_stream = rule_stream.broadcast(rule_descriptor)
    
    # Procesar eventos con reglas
    alert_stream = event_stream \
        .key_by(lambda x: json.loads(x).get(key_by_field, 'global')) \
        .connect(broadcast_stream) \
        .process(EnhancedPatternEngine(rule_descriptor)) \
        .map(lambda x: x, output_type=Types.STRING())
    
    # Sink de alertas
    alert_sink = FlinkKafkaProducer(
        alert_topic,
        SimpleStringSchema(),
        producer_config={'bootstrap.servers': kafka_bootstrap}
    )
    
    alert_stream.add_sink(alert_sink)
    
    # Ejecutar
    print("✅ Job configurado, ejecutando...")
    env.execute("Flink CEP Enhanced Engine v4.0")

if __name__ == '__main__':
    try:
        run()
    except Exception as e:
        print(f"❌ Error fatal: {e}")
        traceback.print_exc()
        sys.exit(1)
