# 🎯 PatternStudio

[🇪🇸 Español](README.es.md) | [🇬🇧 English](README.md)

---

<div align="center">

![PatternStudio Banner](https://img.shields.io/badge/PatternStudio-v1.0-6366f1?style=for-the-badge&logo=apache-flink&logoColor=white)
[![Apache Flink](https://img.shields.io/badge/Apache_Flink-1.18-E6526F?style=for-the-badge&logo=apache-flink&logoColor=white)](https://flink.apache.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.104-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![License](https://img.shields.io/badge/License-MIT-yellow?style=for-the-badge)](LICENSE)

**Plataforma de Complex Event Processing con Despliegue Dinámico de Patrones**

*Crea, despliega y monitoriza patrones de eventos complejos en tiempo real sin reiniciar tu pipeline de procesamiento.*

[🚀 Inicio Rápido](#-inicio-rápido) • [📖 Documentación](#-arquitectura) • [🎮 Ejemplos](#-ejemplos-de-uso) • [🤝 Contribuir](#-contribuciones)

</div>

---

## v2 (en desarrollo, privada)

En la rama `v2` se está desarrollando una reescritura (motor CEP en Python puro y runtime
particionado sobre Kafka) que no se ha publicado. El resto de este README describe la v1. La guía del
runtime, que indica también lo que no se ha verificado, está en [docs/runtime.md](docs/runtime.md)
(en inglés).

### API v2

La API REST `/v2` gestiona reglas (con versiones, validación, explicación y simulación), recibe
eventos y sirve las alertas por consulta, en directo o por webhook. Funciona por sí sola, evaluando
los eventos en su propio proceso, o delante de los workers de Kafka. Hay un cliente de Python y un
generador opcional de reglas con IA. La interfaz web todavía no la usa. Desde un clon de la rama `v2`:

```bash
pip install -e .[api,sdk]
export PATTERNSTUDIO_API_TOKENS=dev-token
python -m patternstudio.api serve --embedded
# en otra terminal
PATTERNSTUDIO_TOKEN=dev-token python examples/api_quickstart.py
```

La guía es [docs/api.md](docs/api.md) (en inglés), con los límites, los riesgos conocidos y lo que no
se ha verificado. Para evaluar eventos dentro de tu propio programa, sin servidor, mira
[examples/embedded_library.py](examples/embedded_library.py).

---

## ✨ Características Principales

### 🎨 **Interfaz Visual Intuitiva**
- **Wizard de 4 pasos** para crear patrones sin conocimientos técnicos
- **6 tipos de patrones** predefinidos: Simple, Tumbling, Sliding, Session, Join, Sequence
- **Visualización en tiempo real** de alertas con animaciones fluidas
- **Templates listos para usar** para casos comunes

### 🤖 **Asistente IA Integrado**
- Genera patrones desde **lenguaje natural** usando Gemini AI
- *Ejemplo: "Detecta temperatura promedio mayor a 75 en los últimos 60 segundos"*
- Conversión automática a configuración JSON validada

### 🔥 **Hot Deploy (Despliegue en Caliente)**
- Actualiza reglas **sin reiniciar** el cluster de Flink
- **Broadcast State Pattern** para propagación instantánea
- Persistencia automática de patrones en archivo JSON

### 📊 **Operadores Avanzados**
**Comparación:**
- Numéricos: `>`, `<`, `==`, `!=`, `>=`, `<=`, `between`
- Texto: `regex`, `contains`, `starts_with`, `ends_with`, `in`

**Agregaciones:**
- Estadísticas: `avg`, `sum`, `max`, `min`, `count`, `stddev`, `variance`
- Percentiles: `p50`, `p90`, `p95`, `p99`
- Avanzadas: `rate` (eventos/seg), `delta` (diferencia)

---

## 🏗️ Arquitectura

```mermaid
graph TB
    subgraph Frontend["🎨 Frontend (Bootstrap 5)"]
        UI[Interfaz Visual]
        Wizard[Wizard de Patrones]
        AI[Asistente IA]
    end

    subgraph Backend["⚙️ Backend (FastAPI)"]
        API[REST API]
        Validation[Validación Pydantic]
        Templates[Sistema de Templates]
    end

    subgraph Processing["🔥 Motor de Procesamiento"]
        Flink[Apache Flink 1.18]
        Engine[Pattern Engine]
        State[Broadcast State]
    end

    subgraph Data["📦 Capa de Datos"]
        Kafka[Apache Kafka]
        DB[(Patterns DB)]
    end

    subgraph Sources["📡 Fuentes de Datos"]
        Sensors[Sensores IoT]
        Events[Eventos de Negocio]
        Logs[Logs de Aplicación]
    end

    UI --> Wizard
    Wizard --> AI
    Wizard --> API
    AI --> API
    API --> Validation
    API --> Templates
    API --> Kafka
    API --> DB

    Sources --> Kafka
    Kafka --> Flink
    Flink --> Engine
    Engine --> State
    State --> |Alertas| Frontend

    style Frontend fill:#667eea
    style Backend fill:#764ba2
    style Processing fill:#f093fb
    style Data fill:#4facfe
```

### 📦 Componentes del Sistema

| Componente | Tecnología | Puerto | Descripción |
|------------|-----------|---------|-------------|
| **API** | FastAPI + Pydantic | 8000 | Control plane, validación y persistencia |
| **Flink JobManager** | Apache Flink 1.18 | 8081 | Coordinador del cluster |
| **Flink TaskManager** | PyFlink | - | Worker de procesamiento |
| **Kafka** | Apache Kafka 3.5 | 9092 | Bus de mensajes |
| **Zookeeper** | Apache ZooKeeper | 2181 | Coordinación de Kafka |
| **Frontend** | Bootstrap 5 + Vanilla JS | 80 | Interfaz de usuario |

---

## 🚀 Inicio Rápido

### Prerrequisitos

- Docker >= 20.10
- Docker Compose >= 2.0
- 8GB RAM disponible (recomendado)

### Instalación

1. **Clonar el repositorio**
```bash
git clone https://github.com/tu-usuario/patternstudio.git
cd patternstudio
```

2. **Levantar la infraestructura**
```bash
docker-compose up -d
```

> ⏳ **Nota:** La primera vez tarda ~60 segundos mientras se descargan las imágenes y arranca Kafka.

3. **Verificar el estado**
```bash
docker-compose ps
```

Deberías ver todos los servicios en estado `Up`.

4. **Desplegar el Job de Flink**
```bash
docker-compose exec jobmanager /opt/flink/bin/flink run -py /opt/flink/job.py -d
```

5. **Abrir la interfaz**
- **Frontend:** http://localhost:8080
- **Flink Dashboard:** http://localhost:8081
- **API Docs:** http://localhost:8000/docs

---

## 🌐 Modos de Despliegue

PatternStudio soporta dos modos de ejecución: **Nodo Único** (para desarrollo/pruebas) y **Cluster Distribuido** (para producción/rendimiento en dispositivos como Raspberry Pi).

### Opción A: Nodo Único (Por defecto)

Todo el stack corre en una sola máquina. Ideal para probar en tu PC.

```bash
# Crea tu archivo .env con las claves
docker compose up -d --build
```

### Opción B: Cluster Distribuido (Master-Slave) 🏗️

Permite distribuir la carga de procesamiento entre varias máquinas (ej: 1 Raspberry Pi 4 como Master y 3 Raspberrys como Workers).

#### Requisitos Previos

* Todas las máquinas deben estar en la misma red local.
* Se recomienda usar IPs estáticas.
* El código fuente (`flink_job/`) debe estar presente en todas las máquinas workers.

#### Paso 1: Configurar el Nodo Maestro (Cerebro)

En la máquina principal (ej: `192.168.1.10`), crea un archivo `.env` con la IP real:

```bash
# .env en el MASTER
MASTER_IP=192.168.1.10
GEMINI_API_KEY=tu_api_key_aqui
JOB_PARALLELISM=12
```

Arranca el stack maestro (Kafka + Zookeeper + Flink JobManager + API):

```bash
docker compose -f docker-compose-master.yml up -d --build
```

#### Paso 2: Configurar Nodos Worker (Músculo)

En cada máquina worker (ej: `192.168.1.11`), copia la carpeta del proyecto. Crea un archivo `.env` apuntando al maestro:

```bash
# .env en el WORKER
MASTER_IP=192.168.1.10   # IP del Maestro
WORKER_IP=192.168.1.11   # IP de ESTA máquina
```

Arranca el worker:

```bash
docker compose -f docker-compose-slave.yml up -d --build
```

¡Listo! El worker se conectará automáticamente al cluster y aumentará la capacidad de procesamiento.

---

## 🎮 Ejemplos de Uso

### 1️⃣ Patrón Simple (Tiempo Real)

**Caso de Uso:** Detectar temperatura crítica instantáneamente

**Wizard:**
1. Seleccionar tipo: **Simple**
2. Campo: `temperature`
3. Operador: `>`
4. Valor: `80`
5. Nombre: "Temperatura Crítica"
6. Severidad: `critical`

**JSON Equivalente:**
```json
{
  "name": "Temperatura Crítica",
  "severity": "critical",
  "window_type": "simple",
  "logic": {
    "field": "temperature",
    "operator": ">",
    "value": 80
  }
}
```

---

### 2️⃣ Ventana Deslizante con Percentil 95

**Caso de Uso:** Alertar si el p95 de latencia supera 500ms en los últimos 2 minutos

**Configuración:**
```json
{
  "name": "Latencia Alta (P95)",
  "severity": "warning",
  "window_type": "sliding",
  "logic": {
    "field": "latency_ms",
    "window_seconds": 120,
    "aggregator": "p95",
    "operator": ">",
    "value": 500
  }
}
```

---

### 3️⃣ Ventana de Sesión

**Caso de Uso:** Detectar más de 5 errores en una sesión de usuario (con gap de 30 segundos)

**Configuración:**
```json
{
  "name": "Sesión con Errores",
  "severity": "warning",
  "window_type": "session",
  "logic": {
    "field": "error_code",
    "session_gap_seconds": 30,
    "aggregator": "count",
    "operator": ">",
    "value": 5
  }
}
```

---

### 4️⃣ Join de Eventos (Correlación)

**Caso de Uso:** Correlacionar pedidos con pagos en menos de 1 minuto

**Configuración:**
```json
{
  "name": "Pedido con Pago",
  "severity": "info",
  "window_type": "join",
  "logic": {
    "target_event_type": "payment",
    "join_key_field": "order_id",
    "within_ms": 60000
  }
}
```

---

### 5️⃣ Secuencia de Eventos

**Caso de Uso:** Detectar el flujo completo de compra (view → cart → checkout)

**Configuración:**
```json
{
  "name": "Customer Journey Completo",
  "severity": "info",
  "window_type": "sequence",
  "logic": {
    "within_seconds": 300,
    "steps": [
      {"field": "action", "operator": "==", "value": "page_view"},
      {"field": "action", "operator": "==", "value": "add_to_cart"},
      {"field": "action", "operator": "==", "value": "checkout"}
    ]
  }
}
```

---

### 6️⃣ Usando el Asistente IA

**Prompt en lenguaje natural:**
```
"Quiero una alerta si el promedio de temperatura supera 75 grados 
en una ventana deslizante de 60 segundos"
```

**El sistema genera automáticamente:**
```json
{
  "name": "Alta Temperatura Sostenida",
  "description": "Promedio de temperatura mayor a 75°C en 60 segundos",
  "severity": "warning",
  "window_type": "sliding",
  "logic": {
    "field": "temperature",
    "window_seconds": 60,
    "aggregator": "avg",
    "operator": ">",
    "value": 75
  }
}
```

---

## 📡 API REST

### Endpoints Principales

#### **GET** `/patterns`
Lista todos los patrones desplegados.

```bash
curl http://localhost:8000/patterns
```

#### **POST** `/patterns`
Crea y despliega un nuevo patrón.

```bash
curl -X POST http://localhost:8000/patterns \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Test Pattern",
    "severity": "info",
    "window_type": "simple",
    "logic": {"field": "value", "operator": ">", "value": 50}
  }'
```

#### **DELETE** `/patterns/{pattern_id}`
Elimina un patrón.

```bash
curl -X DELETE http://localhost:8000/patterns/P-abc123
```

#### **POST** `/ai-generate`
Genera un patrón usando IA.

```bash
curl -X POST http://localhost:8000/ai-generate \
  -H "Content-Type: application/json" \
  -d '{"prompt": "Detecta temperatura > 80"}'
```

#### **GET** `/templates`
Obtiene templates predefinidos.

```bash
curl http://localhost:8000/templates
```

#### **WebSocket** `/ws/alerts`
Stream de alertas en tiempo real.

```javascript
const ws = new WebSocket('ws://localhost:8000/ws/alerts');
ws.onmessage = (event) => {
  const alert = JSON.parse(event.data);
  console.log('Nueva alerta:', alert);
};
```

---

## 🔧 Configuración

### Variables de Entorno

Crea un archivo `.env` en la raíz:

```bash
# Kafka
KAFKA_BROKER=kafka:29092

# Gemini AI (Opcional)
GEMINI_API_KEY=tu-api-key-aqui

# Flink
FLINK_PARALLELISM=1
```

### Persistencia

Los patrones se guardan automáticamente en:
```
/data/patterns_db.json
```

Para respaldar:
```bash
docker cp patternstudio-api:/data/patterns_db.json ./backup.json
```

---

## 🐛 Troubleshooting

### Problema: API no conecta a Kafka

**Síntoma:** Logs muestran `NoBrokersAvailable`

**Solución:**
```bash
# Esperar 30 segundos y reiniciar
docker-compose restart api
```

### Problema: Flink Job falla al iniciar

**Síntoma:** `ModuleNotFoundError` en logs

**Solución:**
```bash
# Reconstruir con caché limpia
docker-compose build --no-cache flink
docker-compose up -d
```

### Problema: No aparecen alertas

**Síntoma:** Frontend no muestra eventos

**Verificación:**
```bash
# Comprobar logs del TaskManager
docker-compose logs -f taskmanager

# Comprobar eventos en Kafka
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic detected-alerts \
  --from-beginning
```

---

## 📊 Monitoreo

### Métricas de Flink

Accede al dashboard de Flink: http://localhost:8081

- **Jobs:** Estado de los trabajos en ejecución
- **Task Managers:** Recursos y paralelismo
- **Checkpoints:** Estado de la persistencia

### Logs

```bash
# Todos los servicios
docker-compose logs -f

# Solo Flink
docker-compose logs -f taskmanager jobmanager

# Solo API
docker-compose logs -f api
```

---

## 🗺️ Roadmap

### v1.1
- [ ] Soporte para múltiples fuentes de datos (REST, MQTT, PostgreSQL CDC)
- [ ] Dashboard de métricas con Grafana
- [ ] Exportar/importar patrones

### v1.2
- [ ] Autenticación y roles de usuario
- [ ] Versionado de patrones
- [ ] Testing A/B de reglas

### v1.3
- [ ] Editor visual de grafos (React Flow)
- [ ] Machine Learning integrado (anomaly detection)
- [ ] Multi-tenant con aislamiento de datos

---

## 🤝 Contribuciones

¡Las contribuciones son bienvenidas! Por favor:

1. Fork el proyecto
2. Crea una rama para tu feature (`git checkout -b feature/AmazingFeature`)
3. Commit tus cambios (`git commit -m 'Add some AmazingFeature'`)
4. Push a la rama (`git push origin feature/AmazingFeature`)
5. Abre un Pull Request

### Lineamientos

- Código documentado con docstrings
- Tests unitarios para nuevas features
- Seguir PEP 8 para Python
- Commits semánticos (feat, fix, docs, etc.)

---

## 📄 Licencia

Este proyecto está bajo la licencia MIT. Ver [LICENSE](LICENSE) para más detalles.

---

## 🙏 Agradecimientos

- [Apache Flink](https://flink.apache.org/) - Motor de procesamiento de streams
- [FastAPI](https://fastapi.tiangolo.com/) - Framework web moderno
- [Bootstrap](https://getbootstrap.com/) - Framework CSS
- [Google Gemini](https://ai.google.dev/) - Modelo de IA generativa

---

## 📞 Contacto

- **Issues:** [GitHub Issues](https://github.com/tu-usuario/patternstudio/issues)
- **Discussions:** [GitHub Discussions](https://github.com/tu-usuario/patternstudio/discussions)
- **Email:** tu-email@example.com

---

<div align="center">

**Hecho con ❤️ usando Apache Flink y Python**

[⬆ Volver arriba](#-patternstudio)

</div>