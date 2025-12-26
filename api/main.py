import os
import json
import time
import uuid
from typing import List, Optional, Any, Dict
from enum import Enum

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Body
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field, validator
from kafka import KafkaProducer
from aiokafka import AIOKafkaConsumer
import google.generativeai as genai
from i18n import TEXTS

DB_FILE = "/data/patterns_db.json"
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")

if GEMINI_API_KEY:
    genai.configure(api_key=GEMINI_API_KEY)
    model = genai.GenerativeModel('gemini-2.5-flash')

SYSTEM_PROMPT = """Eres un experto en Apache Flink CEP. Tu trabajo es convertir solicitudes en lenguaje natural a patrones JSON válidos.

**TIPOS DE PATRONES:**

1. **simple**: Condición inmediata
   - Ejemplo: "temperatura > 80"
   - JSON: {"field": "temperatura", "operator": ">", "value": 80}

2. **tumbling**: Ventana fija no superpuesta
   - Ejemplo: "promedio de temperatura > 75 en ventanas de 60 segundos"
   - JSON: {"field": "temperatura", "window_seconds": 60, "aggregator": "avg", "operator": ">", "value": 75}

3. **sliding**: Ventana deslizante
   - Similar a tumbling pero se mueve continuamente
   
4. **session**: Agrupa eventos hasta que hay inactividad
   - Ejemplo: "cuenta eventos hasta 10 seg de inactividad, alerta si > 5"
   - JSON: {"field": "event_id", "session_gap_seconds": 10, "aggregator": "count", "operator": ">", "value": 5}

5. **join**: Une dos tipos de eventos por clave
   - Ejemplo: "une pedido con pago por order_id en 60 segundos"
   - JSON: {"target_event_type": "payment", "join_key_field": "order_id", "within_ms": 60000}

6. **sequence**: Secuencia ordenada de eventos
   - Ejemplo: "primero status=pending, luego status=approved en 120 seg"
   - JSON: {"steps": [{"field": "status", "operator": "==", "value": "pending"}, {"field": "status", "operator": "==", "value": "approved"}], "within_seconds": 120}

**OPERADORES DISPONIBLES:**
>, <, ==, !=, >=, <=, between, regex, in, contains, starts_with, ends_with

**AGREGADORES:**
avg, sum, max, min, count, stddev, variance, p50, p90, p95, p99, rate, delta

**RESPONDE SOLO CON JSON EN ESTE FORMATO:**
{
  "name": "Nombre descriptivo",
  "description": "Explicación breve",
  "severity": "info|warning|critical",
  "window_type": "simple|tumbling|sliding|session|join|sequence",
  "logic": { ...campos según window_type... }
}
"""

class WindowType(str, Enum):
    SIMPLE = "simple"
    TUMBLING = "tumbling"
    SLIDING = "sliding"
    SESSION = "session"
    JOIN = "join"
    SEQUENCE = "sequence"

class Operator(str, Enum):
    GT = ">"
    LT = "<"
    EQ = "=="
    NEQ = "!="
    GTE = ">="
    LTE = "<="
    BETWEEN = "between"
    REGEX = "regex"
    IN = "in"
    CONTAINS = "contains"
    STARTS_WITH = "starts_with"
    ENDS_WITH = "ends_with"

class Aggregator(str, Enum):
    AVG = "avg"
    SUM = "sum"
    MAX = "max"
    MIN = "min"
    COUNT = "count"
    STDDEV = "stddev"
    VARIANCE = "variance"
    PERCENTILE_50 = "p50"
    PERCENTILE_90 = "p90"
    PERCENTILE_95 = "p95"
    PERCENTILE_99 = "p99"
    RATE = "rate"
    DELTA = "delta"

class LogicType(str, Enum):
    AND = "AND"
    OR = "OR"
    NOT = "NOT"

class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"

class SimpleCondition(BaseModel):
    field: str = Field(..., description="Campo a evaluar / Field to evaluate")
    operator: Operator
    value: Any = Field(..., description="Valor de comparación / Comparison value")

class WindowCondition(BaseModel):
    field: str
    window_seconds: int = Field(gt=0, le=3600, description="Duración ventana (seg) / Window duration (sec)")
    aggregator: Aggregator
    operator: Operator
    value: float

class SessionCondition(BaseModel):
    field: str
    session_gap_seconds: int = Field(gt=0, le=600)
    aggregator: Aggregator
    operator: Operator
    value: float

class JoinCondition(BaseModel):
    target_event_type: str = Field(..., description="Evento objetivo / Target event")
    join_key_field: str = Field(..., description="Clave de unión / Join key")
    within_ms: int = Field(gt=0, le=300000)
    optional_condition: Optional[SimpleCondition] = None

class SequenceStep(BaseModel):
    field: str
    operator: Operator
    value: Any
    timeout_seconds: Optional[int] = None

class SequenceCondition(BaseModel):
    steps: List[SequenceStep] = Field(..., min_items=2, max_items=10)
    within_seconds: int = Field(gt=0, le=3600)

class ComplexLogic(BaseModel):
    type: LogicType
    conditions: List[Any] = Field(..., min_items=1)

class Pattern(BaseModel):
    id: str = Field(default_factory=lambda: f"P-{uuid.uuid4().hex[:8]}")
    name: str = Field(..., min_length=3, max_length=100, description="Nombre único / Unique name")
    description: Optional[str] = Field(None, max_length=500)
    severity: Severity = Severity.INFO
    window_type: WindowType
    logic: Dict[str, Any]
    enabled: bool = True
    tags: List[str] = Field(default_factory=list)
    created_at: Optional[float] = Field(default_factory=time.time)
    
    @validator('logic')
    def validate_logic(cls, v, values):
        window_type = values.get('window_type')
        if window_type == WindowType.SIMPLE:
            if 'type' in v and v['type'] in ['AND', 'OR', 'NOT']: return v
            if 'field' not in v or 'operator' not in v: raise ValueError("Simple condition requires 'field' and 'operator'")
        elif window_type in [WindowType.TUMBLING, WindowType.SLIDING]:
            if 'field' not in v or 'window_seconds' not in v or 'aggregator' not in v: raise ValueError(f"{window_type} requires 'field', 'window_seconds', 'aggregator'")
        elif window_type == WindowType.SESSION:
            if 'field' not in v or 'session_gap_seconds' not in v: raise ValueError("Session requires 'field' and 'session_gap_seconds'")
        elif window_type == WindowType.JOIN:
            if 'target_event_type' not in v or 'join_key_field' not in v: raise ValueError("Join requires 'target_event_type' and 'join_key_field'")
        elif window_type == WindowType.SEQUENCE:
            if 'steps' not in v or len(v.get('steps', [])) < 2: raise ValueError("Sequence requires at least 2 steps")
        return v

class AIGenerateRequest(BaseModel):
    prompt: str = Field(..., min_length=10, max_length=1000, description="Instrucción en lenguaje natural / Natural language prompt")
    context: Optional[Dict[str, Any]] = None

_producer = None

def get_producer():
    global _producer
    if _producer is None:
        try:
            _producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                api_version=(2, 0, 2)
            )
            print("✅ Kafka Producer conectado")
        except Exception as e:
            print(f"❌ Kafka Error: {e}")
            raise e
    return _producer

def load_db() -> Dict[str, dict]:
    if not os.path.exists(DB_FILE): return {}
    try:
        with open(DB_FILE, 'r') as f: return json.load(f)
    except: return {}

def save_db(data: Dict[str, dict]):
    os.makedirs(os.path.dirname(DB_FILE), exist_ok=True)
    with open(DB_FILE, 'w') as f: json.dump(data, f, indent=2)

def create_app(lang: str = "es") -> FastAPI:
    
    t = TEXTS.get(lang, TEXTS["es"])
    meta = t["meta"]
    ep = t["endpoints"]
    
    tag_patterns = meta["tags"][0]["name"]
    tag_ai = meta["tags"][1]["name"]
    tag_sys = meta["tags"][2]["name"]
    tag_stream = meta["tags"][3]["name"]

    app = FastAPI(
        title=meta["title"],
        description=meta["description"],
        version="1.0",
        openapi_tags=meta["tags"],
        docs_url="/docs",
        redoc_url="/redoc"
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.on_event("startup")
    async def startup_event():
        print(f"🚀 {meta['title']} Startup...")
        if lang == "es":
            time.sleep(2)
            db = load_db()
            if db:
                try:
                    p = get_producer()
                    for pid, data in db.items():
                        if data.get('enabled', True):
                            data['action'] = 'UPSERT'
                            p.send('rules-control', data)
                    p.flush()
                    print(f"✅ Patterns restored")
                except: pass

    # --- Endpoints ---

    @app.get("/health", tags=[tag_sys], summary=ep["health"])
    def health_check():
        return {"status": "healthy", "kafka": KAFKA_BROKER, "ai": GEMINI_API_KEY is not None}

    @app.get("/patterns", tags=[tag_patterns], summary=ep["list"])
    def list_patterns(enabled_only: bool = False):
        db = load_db()
        if enabled_only: return {k: v for k, v in db.items() if v.get('enabled', True)}
        return db

    @app.get("/patterns/{pattern_id}", tags=[tag_patterns], summary=ep["get"])
    def get_pattern(pattern_id: str):
        db = load_db()
        if pattern_id not in db: raise HTTPException(404, "Not found")
        return db[pattern_id]

    @app.post("/patterns", response_model=Pattern, tags=[tag_patterns], 
              summary=ep["create"]["sum"], description=ep["create"]["desc"])
    def create_pattern(pattern: Pattern):
        db = load_db()
        for eid, epat in db.items():
            if eid != pattern.id and epat['name'] == pattern.name:
                raise HTTPException(400, "Name exists")
        
        p_dict = pattern.dict()
        db[pattern.id] = p_dict
        save_db(db)
        try:
            p_dict['action'] = 'UPSERT'
            get_producer().send('rules-control', p_dict)
        except Exception as e: print(f"Kafka Err: {e}")
        return pattern

    @app.patch("/patterns/{pattern_id}/toggle", tags=[tag_patterns], summary=ep["toggle"])
    def toggle_pattern(pattern_id: str):
        db = load_db()
        if pattern_id not in db: raise HTTPException(404, "Not found")
        
        db[pattern_id]['enabled'] = not db[pattern_id].get('enabled', True)
        save_db(db)
        
        try:
            action = 'UPSERT' if db[pattern_id]['enabled'] else 'DELETE'
            payload = db[pattern_id].copy() if action == 'UPSERT' else {'id': pattern_id}
            payload['action'] = action
            get_producer().send('rules-control', payload)
        except: pass
        return {"id": pattern_id, "enabled": db[pattern_id]['enabled']}

    @app.delete("/patterns/{pattern_id}", tags=[tag_patterns], summary=ep["delete"])
    def delete_pattern(pattern_id: str):
        db = load_db()
        if pattern_id not in db: raise HTTPException(404, "Not found")
        del db[pattern_id]
        save_db(db)
        try:
            get_producer().send('rules-control', {'id': pattern_id, 'action': 'DELETE'})
        except: pass
        return {"status": "deleted", "id": pattern_id}

    @app.post("/ai-generate", tags=[tag_ai], summary=ep["ai"]["sum"], description=ep["ai"]["desc"])
    def ai_generate(req: AIGenerateRequest):
        if not GEMINI_API_KEY: raise HTTPException(500, "AI not configured")
        try:
            prompt = f"{SYSTEM_PROMPT}\n\nUSER: {req.prompt}\nJSON:"
            resp = model.generate_content(prompt)
            text = resp.text.strip()
            if "```json" in text: text = text.split("```json")[1].split("```")[0]
            elif "```" in text: text = text.split("```")[1].split("```")[0]
            data = json.loads(text[text.find('{'):text.rfind('}')+1])
            return {"success": True, "pattern": data}
        except Exception as e:
            raise HTTPException(400, f"AI Error: {str(e)}")

    @app.get("/templates", tags=[tag_patterns], summary=ep["templates"])
    def get_templates():
        """Devuelve templates predefinidos"""
        return {
            "high_temperature": {
                "name": "Alta Temperatura",
                "description": "Detecta temperatura sostenida alta",
                "severity": "warning",
                "window_type": "sliding",
                "logic": {
                    "field": "temperature",
                    "window_seconds": 60,
                    "aggregator": "avg",
                    "operator": ">",
                    "value": 75
                }
            },
            "rapid_spike": {
                "name": "Pico Rápido",
                "description": "Detecta incremento brusco",
                "severity": "critical",
                "window_type": "tumbling",
                "logic": {
                    "field": "value",
                    "window_seconds": 30,
                    "aggregator": "delta",
                    "operator": ">",
                    "value": 50
                }
            },
            "order_payment_join": {
                "name": "Unión Pedido-Pago",
                "description": "Une pedidos con pagos",
                "severity": "info",
                "window_type": "join",
                "logic": {
                    "target_event_type": "payment",
                    "join_key_field": "order_id",
                    "within_ms": 60000
                }
            },
            "user_journey": {
                "name": "Viaje del Usuario",
                "description": "Secuencia de acciones",
                "severity": "info",
                "window_type": "sequence",
                "logic": {
                    "steps": [
                        {"field": "action", "operator": "==", "value": "page_view"},
                        {"field": "action", "operator": "==", "value": "add_to_cart"},
                        {"field": "action", "operator": "==", "value": "checkout"}
                    ],
                    "within_seconds": 300
                }
            }
        }

    @app.websocket("/ws/alerts")
    async def websocket_endpoint(websocket: WebSocket):
        await websocket.accept()
        group_id = f"ws-{uuid.uuid4().hex[:8]}"
        consumer = AIOKafkaConsumer(
            'detected-alerts', bootstrap_servers=KAFKA_BROKER, 
            group_id=group_id, auto_offset_reset='latest'
        )
        try:
            await consumer.start()
            async for msg in consumer:
                await websocket.send_text(msg.value.decode('utf-8'))
        except Exception: await websocket.close()
        finally: 
            try: await consumer.stop()
            except: pass

    return app

app = create_app("es")
app_en = create_app("en")

app.mount("/en", app_en)

@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/docs")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)