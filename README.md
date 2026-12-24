# 🎯 PatternStudio

[🇪🇸 Español](README.es.md) | [🇬🇧 English](README.md)

---

<div align="center">

![PatternStudio Banner](https://img.shields.io/badge/PatternStudio-v1.0-6366f1?style=for-the-badge&logo=apache-flink&logoColor=white)
[![Apache Flink](https://img.shields.io/badge/Apache_Flink-1.18-E6526F?style=for-the-badge&logo=apache-flink&logoColor=white)](https://flink.apache.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.104-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![License](https://img.shields.io/badge/License-MIT-yellow?style=for-the-badge)](LICENSE)

**Complex Event Processing Platform with Dynamic Pattern Deployment**

*Create, deploy, and monitor complex event patterns in real-time without restarting your processing pipeline.*

[🚀 Quick Start](#-quick-start) • [📖 Documentation](#-architecture) • [🎮 Examples](#-usage-examples) • [🤝 Contributing](#-contributing)

</div>

---

## v2 (in development, private)

A v2 rewrite (pure-Python CEP engine and partitioned Kafka runtime) is in development on the
`v2` branch and is not released. It is not described by the rest of this README, which covers v1.
See [docs/runtime.md](docs/runtime.md) for the v2 runtime guide, including what is not yet verified.

### v2 API

The `/v2` REST API manages rules (with versions, validation, explanation and dry-run), takes events
and serves alerts by query, live stream or webhook. It runs on its own, matching events in its own
process, or in front of the Kafka workers. There is a Python client and an optional AI rule generator.
The web interface does not use it yet. From a clone of the `v2` branch:

```bash
pip install -e .[api,sdk]
export PATTERNSTUDIO_API_TOKENS=dev-token
python -m patternstudio.api serve --embedded
# in another terminal
PATTERNSTUDIO_TOKEN=dev-token python examples/api_quickstart.py
```

[docs/api.md](docs/api.md) is the guide, with the limits, the known risks and what is not verified.
To match events in your own program without a server, see
[examples/embedded_library.py](examples/embedded_library.py).

---

## ✨ Key Features

### 🎨 **Intuitive Visual Interface**
- **4-step wizard** for creating patterns without technical knowledge
- **6 predefined pattern types**: Simple, Tumbling, Sliding, Session, Join, Sequence
- **Real-time alert visualization** with smooth animations
- **Ready-to-use templates** for common use cases

### 🤖 **Integrated AI Assistant**
- Generate patterns from **natural language** using Gemini AI
- *Example: "Detect average temperature above 75 in the last 60 seconds"*
- Automatic conversion to validated JSON configuration

### 🔥 **Hot Deploy**
- Update rules **without restarting** the Flink cluster
- **Broadcast State Pattern** for instant propagation
- Automatic pattern persistence in JSON file

### 📊 **Advanced Operators**
**Comparison:**
- Numeric: `>`, `<`, `==`, `!=`, `>=`, `<=`, `between`
- Text: `regex`, `contains`, `starts_with`, `ends_with`, `in`

**Aggregations:**
- Statistics: `avg`, `sum`, `max`, `min`, `count`, `stddev`, `variance`
- Percentiles: `p50`, `p90`, `p95`, `p99`
- Advanced: `rate` (events/sec), `delta` (difference)

---

## 🏗️ Architecture

```mermaid
graph TB
    subgraph Frontend["🎨 Frontend (Bootstrap 5)"]
        UI[Visual Interface]
        Wizard[Pattern Wizard]
        AI[AI Assistant]
    end

    subgraph Backend["⚙️ Backend (FastAPI)"]
        API[REST API]
        Validation[Pydantic Validation]
        Templates[Template System]
    end

    subgraph Processing["🔥 Processing Engine"]
        Flink[Apache Flink 1.18]
        Engine[Pattern Engine]
        State[Broadcast State]
    end

    subgraph Data["📦 Data Layer"]
        Kafka[Apache Kafka]
        DB[(Patterns DB)]
    end

    subgraph Sources["📡 Data Sources"]
        Sensors[IoT Sensors]
        Events[Business Events]
        Logs[Application Logs]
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
    State --> |Alerts| Frontend

    style Frontend fill:#667eea
    style Backend fill:#764ba2
    style Processing fill:#f093fb
    style Data fill:#4facfe
```

### 📦 System Components

| Component | Technology | Port | Description |
|-----------|-----------|------|-------------|
| **API** | FastAPI + Pydantic | 8000 | Control plane, validation and persistence |
| **Flink JobManager** | Apache Flink 1.18 | 8081 | Cluster coordinator |
| **Flink TaskManager** | PyFlink | - | Processing worker |
| **Kafka** | Apache Kafka 3.5 | 9092 | Message bus |
| **Zookeeper** | Apache ZooKeeper | 2181 | Kafka coordination |
| **Frontend** | Bootstrap 5 + Vanilla JS | 80 | User interface |

---

## 🚀 Quick Start

### Prerequisites

- Docker >= 20.10
- Docker Compose >= 2.0
- 8GB available RAM (recommended)

### Installation

1. **Clone the repository**
```bash
git clone https://github.com/JesusRosaB/PatternStudio.git
cd patternstudio
```

2. **Start the infrastructure**
```bash
docker-compose up -d
```

> ⏳ **Note:** First time takes ~60 seconds while downloading images and starting Kafka.

3. **Check status**
```bash
docker-compose ps
```

You should see all services in `Up` state.

4. **Deploy the Flink Job**
```bash
docker-compose exec jobmanager /opt/flink/bin/flink run -py /opt/flink/job.py -d
```

5. **Open the interface**
- **Frontend:** http://localhost:8080
- **Flink Dashboard:** http://localhost:8081
- **API Docs:** http://localhost:8000/docs

---

## 🌐 Deployment Modes

PatternStudio supports two execution modes: **Single Node** (for development/testing) and **Distributed Cluster** (for production/performance on devices like Raspberry Pi).

### Option A: Single Node (Default)

The entire stack runs on a single machine. Ideal for testing on your PC.

```bash
# Create your .env file with the keys
docker compose up -d --build
```

### Option B: Distributed Cluster (Master-Slave) 🏗️

Allows distributing processing load across multiple machines (e.g., 1 Raspberry Pi 4 as Master and 3 Raspberries as Workers).

#### Prerequisites

* All machines must be on the same local network.
* Static IPs are recommended.
* The source code (`flink_job/`) must be present on all worker machines.

#### Step 1: Configure the Master Node (Brain)

On the main machine (e.g., `192.168.1.10`), create a `.env` file with the actual IP:

```bash
# .env on the MASTER
MASTER_IP=192.168.1.10
GEMINI_API_KEY=your_api_key_here
JOB_PARALLELISM=12
```

Start the master stack (Kafka + Zookeeper + Flink JobManager + API):

```bash
docker compose -f docker-compose-master.yml up -d --build
```

#### Step 2: Configure Worker Nodes (Muscle)

On each worker machine (e.g., `192.168.1.11`), copy the project folder. Create a `.env` file pointing to the master:

```bash
# .env on the WORKER
MASTER_IP=192.168.1.10   # Master IP
WORKER_IP=192.168.1.11   # THIS machine's IP
```

Start the worker:

```bash
docker compose -f docker-compose-slave.yml up -d --build
```

Done! The worker will automatically connect to the cluster and increase processing capacity.

---

## 🎮 Usage Examples

### 1️⃣ Simple Pattern (Real-Time)

**Use Case:** Detect critical temperature instantly

**Wizard:**
1. Select type: **Simple**
2. Field: `temperature`
3. Operator: `>`
4. Value: `80`
5. Name: "Critical Temperature"
6. Severity: `critical`

**JSON Equivalent:**
```json
{
  "name": "Critical Temperature",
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

### 2️⃣ Sliding Window with 95th Percentile

**Use Case:** Alert if p95 latency exceeds 500ms in the last 2 minutes

**Configuration:**
```json
{
  "name": "High Latency (P95)",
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

### 3️⃣ Session Window

**Use Case:** Detect more than 5 errors in a user session (30-second gap)

**Configuration:**
```json
{
  "name": "Error-Prone Session",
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

### 4️⃣ Event Join (Correlation)

**Use Case:** Correlate orders with payments within 1 minute

**Configuration:**
```json
{
  "name": "Order with Payment",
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

### 5️⃣ Event Sequence

**Use Case:** Detect complete purchase flow (view → cart → checkout)

**Configuration:**
```json
{
  "name": "Complete Customer Journey",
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

### 6️⃣ Using the AI Assistant

**Natural language prompt:**
```
"I want an alert if average temperature exceeds 75 degrees 
in a sliding window of 60 seconds"
```

**System automatically generates:**
```json
{
  "name": "Sustained High Temperature",
  "description": "Average temperature above 75°C in 60 seconds",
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

## 📡 REST API

### Main Endpoints

#### **GET** `/patterns`
List all deployed patterns.

```bash
curl http://localhost:8000/patterns
```

#### **POST** `/patterns`
Create and deploy a new pattern.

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
Delete a pattern.

```bash
curl -X DELETE http://localhost:8000/patterns/P-abc123
```

#### **POST** `/ai-generate`
Generate a pattern using AI.

```bash
curl -X POST http://localhost:8000/ai-generate \
  -H "Content-Type: application/json" \
  -d '{"prompt": "Detect temperature > 80"}'
```

#### **GET** `/templates`
Get predefined templates.

```bash
curl http://localhost:8000/templates
```

#### **WebSocket** `/ws/alerts`
Real-time alert stream.

```javascript
const ws = new WebSocket('ws://localhost:8000/ws/alerts');
ws.onmessage = (event) => {
  const alert = JSON.parse(event.data);
  console.log('New alert:', alert);
};
```

---

## 🔧 Configuration

### Environment Variables

Create a `.env` file in the root:

```bash
# Kafka
KAFKA_BROKER=kafka:29092

# Gemini AI (Optional)
GEMINI_API_KEY=your-api-key-here

# Flink
FLINK_PARALLELISM=1
```

### Persistence

Patterns are automatically saved to:
```
/data/patterns_db.json
```

To backup:
```bash
docker cp patternstudio-api:/data/patterns_db.json ./backup.json
```

---

## 🐛 Troubleshooting

### Issue: API doesn't connect to Kafka

**Symptom:** Logs show `NoBrokersAvailable`

**Solution:**
```bash
# Wait 30 seconds and restart
docker-compose restart api
```

### Issue: Flink Job fails to start

**Symptom:** `ModuleNotFoundError` in logs

**Solution:**
```bash
# Rebuild with clean cache
docker-compose build --no-cache flink
docker-compose up -d
```

### Issue: No alerts appear

**Symptom:** Frontend doesn't show events

**Verification:**
```bash
# Check TaskManager logs
docker-compose logs -f taskmanager

# Check events in Kafka
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic detected-alerts \
  --from-beginning
```

---

## 📊 Monitoring

### Flink Metrics

Access Flink dashboard: http://localhost:8081

- **Jobs:** Running job status
- **Task Managers:** Resources and parallelism
- **Checkpoints:** Persistence status

### Logs

```bash
# All services
docker-compose logs -f

# Only Flink
docker-compose logs -f taskmanager jobmanager

# Only API
docker-compose logs -f api
```

---

## 🗺️ Roadmap

### v1.1
- [ ] Support for multiple data sources (REST, MQTT, PostgreSQL CDC)
- [ ] Metrics dashboard with Grafana
- [ ] Export/import patterns

### v1.2
- [ ] Authentication and user roles
- [ ] Pattern versioning
- [ ] A/B testing for rules

### v1.3
- [ ] Visual graph editor (React Flow)
- [ ] Integrated Machine Learning (anomaly detection)
- [ ] Multi-tenant with data isolation

---

## 🤝 Contributing

Contributions are welcome! Please:

1. Fork the project
2. Create your feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit your changes (`git commit -m 'Add some AmazingFeature'`)
4. Push to the branch (`git push origin feature/AmazingFeature`)
5. Open a Pull Request

### Guidelines

- Document code with docstrings
- Unit tests for new features
- Follow PEP 8 for Python
- Semantic commits (feat, fix, docs, etc.)

---

## 📄 License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.

---

## 🙏 Acknowledgments

- [Apache Flink](https://flink.apache.org/) - Stream processing engine
- [FastAPI](https://fastapi.tiangolo.com/) - Modern web framework
- [Bootstrap](https://getbootstrap.com/) - CSS framework
- [Google Gemini](https://ai.google.dev/) - Generative AI model

---

## 📞 Contact

- **Issues:** [GitHub Issues](https://github.com/JesusRosaB/PatternStudio/issues)
- **Discussions:** [GitHub Discussions](https://github.com/JesusRosaB/PatternStudio/discussions)
- **Email:** jesusrosaproyecto@gmail.com

---

<div align="center">

**Made with ❤️ using Apache Flink and Python**

[⬆ Back to top](#-patternstudio)

</div>