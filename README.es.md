# PatternStudio

Español | [English](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/README.md)

PatternStudio vigila flujos de eventos y avisa cuando aparece un patrón: un valor demasiado alto, una media
de cinco minutos, «tres inicios de sesión fallidos y después uno correcto», «un pedido que nadie ha pagado».
El patrón se escribe como una regla, en una consola web o en JSON, y se puede cambiar mientras llegan los
eventos. Está escrito en Python y no necesita Java ni Spark: un proceso en tu ordenador, o workers sobre
Kafka en tres máquinas, de las que puede fallar cualquiera.

![De una frase a una regla, su diagrama y una prueba con eventos de ejemplo, en la consola web](docs/images/first-rule.gif)

> **Estado: 2.1.0, Beta.** La instalación de tres nodos, la actualización desde 2.0 y la pérdida de un broker están
> cubiertas por pruebas automáticas (unitarias, de integración y de fallos) que se ejecutan en CI. La versión 3.0 añadirá
> las pruebas largas en máquinas físicas y marcará PatternStudio como estable. Qué está comprobado y qué falta:
> [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/runtime.md#what-is-not-verified) (en inglés).

**Contenido:** [Primeros pasos](#primeros-pasos-en-60-segundos) · [La consola web](#la-consola-web) ·
[Qué puede expresar una regla](#qué-puede-expresar-una-regla) · [Modos de uso](#modos-de-uso) ·
[Reglas a partir de lenguaje natural](#reglas-a-partir-de-lenguaje-natural) · [Configuración](#configuración) ·
[Límites y seguridad](#límites-y-seguridad) · [Documentación](#documentación)

## Primeros pasos en 60 segundos

Necesitas Python 3.12 o posterior y Git. El paquete todavía no está en PyPI, así que se instala desde un clon.

**1. Instala.** En Linux o macOS:

```bash
git clone --branch v2.1.0 https://github.com/JesusRosaB/PatternStudio.git
cd PatternStudio
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[api,sdk]"
```

En Windows, con PowerShell. Con Python 3.12, `pip install -e` no funciona en una carpeta cuya ruta tenga letras como
`ú`; ahí usa Python 3.13 o posterior, u otra carpeta:

```powershell
git clone --branch v2.1.0 https://github.com/JesusRosaB/PatternStudio.git
cd PatternStudio
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[api,sdk]"
```

**2. Arranca el servidor.** El token es una contraseña que eliges tú. Las reglas se guardan en el fichero `rules.db`.

```bash
export PATTERNSTUDIO_API_TOKENS=dev-token
python -m patternstudio.api serve --embedded --db rules.db
```

```powershell
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
python -m patternstudio.api serve --embedded --db rules.db
```

**3. Crea una regla y mira una alerta.** Abre <http://127.0.0.1:8000/ui/> y escribe el token, `dev-token`. La
consola sale en el idioma del navegador, si es español o inglés; se cambia abajo a la izquierda. Después:

1. Elige **Crear la primera regla** (más adelante será **Nueva regla**) y la plantilla **Temperatura alta**: la
   media del último minuto supera 75.
2. Elige **Guardar y activar**.
3. Elige **Probar**, después **Cargar un ejemplo** y **Hacer la prueba**. La consola escribe eventos que encajan con
   la regla y muestra las alertas que provocarían. En el servidor no cambia nada.
4. Elige **Enviar en vivo…** para mandar esos eventos al servidor, confirma y abre **Ver las alertas**.

`Ctrl+C` detiene el servidor.

**¿Solo quieres echar un vistazo?** Esto arranca una demostración con reglas de ejemplo, en memoria, en
<http://127.0.0.1:8010/ui/>. El token es `demo-token`. Su asistente es un sustituto que solo conoce una regla, la
de la animación de arriba; no se llama a ningún modelo de IA.

```
python scripts/console_demo.py
```

## La consola web

El servidor la ofrece en `/ui/`, en español e inglés, con tema claro y oscuro. No necesita Node.js y no carga
nada de otros sitios. El navegador guarda el token hasta que cierras la pestaña. Las imágenes son de la
versión en inglés.

**Reglas.** Búscalas, actívalas o desactívalas, bórralas o vuelve a una versión anterior.

![La lista de reglas, cada una con su gravedad, sus etiquetas y un interruptor](docs/images/rules.png)

**Editor.** Empieza con una frase, una plantilla o una regla vacía. Modifícala con bloques o en JSON; el diagrama y
la explicación con palabras siguen cada cambio. El cuadro para la frase necesita un
[servicio de IA](#reglas-a-partir-de-lenguaje-natural); todo lo demás funciona sin él.

![La regla creada a partir de una frase: su diagrama y lo que hace explicado con palabras](docs/images/editor.png)

![La misma regla en bloques: su nombre, su gravedad y sus condiciones](docs/images/editor-blocks.png)

**Probar.** Prueba una regla con eventos que pegas tú, o con un ejemplo que escribe la consola. En el servidor no
cambia nada.

![La página de prueba: tres eventos a la izquierda y la alerta que provocan a la derecha](docs/images/test.png)

**Alertas.** Aparecen en el momento, con los eventos que las causaron. Se filtran por regla o por gravedad.

![La página de alertas, conectada en directo, con una alerta abierta](docs/images/alerts.png)

Con [varias instancias](#4-tres-máquinas), la página sigue las alertas con un cursor que todas las instancias
entienden, así que continúa donde estaba cuando un balanceador de carga la manda a otra instancia. Abajo, la dirección
cambia de una instancia a la otra cada 3 segundos (`python scripts/console_demo.py --replicated`); no falta ni se
repite ninguna alerta:

![Diez alertas llegan una a una a la página de alertas mientras dos instancias se turnan detrás de una dirección](docs/images/alerts-live.gif)

En **Ajustes** están los límites del servidor, la descripción de tus streams (flujos de eventos) y los webhooks, que
envían cada alerta a otro programa.

## Qué puede expresar una regla

| Para detectar | Usa |
|---|---|
| una lectura por encima de 80 | un evento con una condición |
| una media por encima de 240 en los últimos 5 minutos | una ventana con un agregado |
| tres inicios de sesión fallidos y después uno correcto | una secuencia con un paso repetido |
| un pedido sin pago en 10 minutos | una secuencia con un paso que **no** debe ocurrir |
| una tarjeta usada en dos países | una secuencia que compara un evento con otro anterior |
| una fuga y una caída de presión, en cualquier orden | `all_of` |
| un pedido en un stream y su pago en otro | una secuencia sobre dos streams |

Este es el pedido sin pago, en JSON:

```json
{
  "ir_version": 3,
  "id": "unpaid-order",
  "name": "Order without payment",
  "severity": "warning",
  "partition_by": ["order_id"],
  "pattern": {
    "kind": "sequence",
    "within_ms": 600000,
    "steps": [
      {"event": {"kind": "event", "where": {"kind": "cmp", "field": "type", "op": "==", "value": "order"}}},
      {"event": {"kind": "event", "where": {"kind": "cmp", "field": "type", "op": "==", "value": "payment"}}, "mode": "not"}
    ]
  }
}
```

`partition_by` separa cada pedido de los demás. Para sensores o usuarios, pon el campo que los identifica.

| | |
|---|---|
| Condiciones | `>`, `<`, `>=`, `<=`, `==`, `!=`, `between`, `in`, `contains`, `starts_with`, `ends_with`, `regex`, `exists`, combinadas con `and`, `or`, `not` |
| Ventanas | `tumbling` (bloques fijos de tiempo), `sliding` (el último tramo de tiempo), `session` (hasta que dejan de llegar eventos durante un rato) |
| Agregados | `avg`, `sum`, `min`, `max`, `count`, `stddev`, `variance`, `p50`, `p90`, `p95`, `p99`, `rate`, `delta`, `first`, `last`, `distinct_count` |
| Combinaciones | `sequence`, `all_of`, `any_of` |
| Alertas | una gravedad (`info`, `warning`, `critical`), los eventos que coincidieron y `cooldown_ms`, un silencio después de cada alerta |

## Modos de uso

Se puede usar de cuatro formas, con las mismas reglas y el mismo motor:

| | Qué se ejecuta | Para qué sirve |
|---|---|---|
| [**Biblioteca**](#1-biblioteca-dentro-de-tu-programa) | el motor, dentro de tu programa | añadir reglas a una aplicación en Python |
| [**Un servidor**](#2-un-servidor) | la consola web, la API HTTP y el motor en un solo proceso | probarlo, una sola máquina |
| [**Kafka**](#3-kafka) | la consola y la API por delante de Kafka, y varios workers, en una o más máquinas | más carga, eventos que ya están en Kafka |
| [**Tres máquinas**](#4-tres-máquinas) | tres brokers de Kafka, workers e instancias de la API que comparten sus reglas a través de Kafka | producción: puede fallar cualquier máquina |

Un servidor lo tiene todo en un proceso. Con Kafka, los workers se reparten las particiones de los eventos y guardan
su estado en Kafka, así que una partición pasa a otro worker cuando uno se detiene:

```mermaid
flowchart LR
    subgraph one["Un servidor"]
        C1["consola, cliente de Python,<br>cualquier cliente HTTP"] --> A1["API + motor<br>(reglas en SQLite)"]
    end
    subgraph kafka["Kafka"]
        C2["consola, clientes"] --> A2["API"]
        P["tus productores"] --> K[("Kafka: eventos, reglas,<br>alertas, estado")]
        A2 --> K
        K <--> W["workers, un motor<br>por partición"]
    end
```

En tres máquinas, cada una ejecuta un broker, workers y una API. Las APIs guardan reglas, versiones, streams y
webhooks en un topic propio, así que cualquiera de ellas acepta cambios y sirve las alertas:

```mermaid
flowchart LR
    C["consola, cliente de Python,<br>cualquier cliente HTTP"] --> LB["balanceador de carga<br>(o el cliente prueba cada dirección)"]
    subgraph m1["máquina 1"]
        A1["API"] ~~~ W1["workers"] ~~~ K1[("broker")]
    end
    subgraph m2["máquina 2"]
        A2["API"] ~~~ W2["workers"] ~~~ K2[("broker")]
    end
    subgraph m3["máquina 3"]
        A3["API"] ~~~ W3["workers"] ~~~ K3[("broker")]
    end
    LB --> A1 & A2 & A3
    K1 -.-|"réplicas, TLS"| K2 -.- K3
```

Instala lo que necesite tu modo. No quites las comillas: en algunas shells los corchetes tienen un significado
propio.

| Modo | Orden, dentro del clon |
|---|---|
| Biblioteca | `pip install -e .` |
| Un servidor y el cliente de Python | `pip install -e ".[api,sdk]"` |
| Kafka, tres máquinas | `pip install -e ".[api,sdk,kafka]"`, o solo Docker |
| Reglas a partir de lenguaje natural | añade `ai`: `pip install -e ".[api,sdk,ai]"` |

### 1. Biblioteca, dentro de tu programa

Tú pasas los eventos y la hora; el motor devuelve las coincidencias. Sin servidor, sin ficheros y sin red.

```python
from patternstudio import Engine, Rule

rule = Rule.model_validate({
    "ir_version": 3,
    "id": "two-hot",
    "name": "Two hot readings within a minute",
    "partition_by": ["sensor_id"],
    "pattern": {
        "kind": "sequence",
        "within_ms": 60_000,
        "steps": [{
            "event": {"kind": "event", "alias": "hot",
                      "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}},
            "quantifier": {"min": 2, "max": 2},
        }],
    },
})

engine = Engine()
engine.add_rule(rule)

events = [
    (1_000, {"sensor_id": "s1", "temp": 85}),
    (2_000, {"sensor_id": "s2", "temp": 95}),
    (3_000, {"sensor_id": "s1", "temp": 91}),
]
for n, (ts_ms, event) in enumerate(events):
    for match in engine.on_event(event, ts_ms=ts_ms, event_id=str(n)):
        print(match.rule_name, match.partition_key)
```

Escribe `Two hot readings within a minute ('s1',)`. Las reglas que esperan algo que no ocurre necesitan además
`engine.on_watermark(ts_ms)`, que indica hasta dónde ha avanzado el tiempo. Lo muestra
[examples/embedded_library.py](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/examples/embedded_library.py):

```
python examples/embedded_library.py
```

### 2. Un servidor

Arráncalo como en los [primeros pasos](#primeros-pasos-en-60-segundos). Además de la consola, tiene una API HTTP y un
cliente de Python. Ejecuta esto en otra terminal mientras el servidor está en marcha. Las pausas son para el
[modo Kafka](#3-kafka); un solo servidor no las necesita.

**Con curl:** crea una regla, envía dos eventos y lee la alerta.

```bash
curl -X POST http://127.0.0.1:8000/v2/rules \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"ir_version": 3, "id": "hot", "name": "Hot sensor", "severity": "critical",
       "partition_by": ["sensor_id"],
       "pattern": {"kind": "event",
                   "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}'
sleep 1
curl -X POST http://127.0.0.1:8000/v2/events \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'
sleep 2
curl http://127.0.0.1:8000/v2/alerts -H "Authorization: Bearer dev-token"
```

**Con PowerShell:**

```powershell
$api = "http://127.0.0.1:8000/v2"
$auth = @{ Authorization = "Bearer dev-token" }

$rule = @'
{"ir_version": 3, "id": "hot-ps", "name": "Hot sensor (PowerShell)", "severity": "critical",
 "partition_by": ["sensor_id"],
 "pattern": {"kind": "event",
             "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}
'@
Invoke-RestMethod "$api/rules" -Method Post -Headers $auth -ContentType "application/json" -Body $rule
Start-Sleep 1

$events = '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'
Invoke-RestMethod "$api/events" -Method Post -Headers $auth -ContentType "application/json" -Body $events
Start-Sleep 2

(Invoke-RestMethod "$api/alerts" -Headers $auth).alerts
```

**Con el cliente de Python** (activa el entorno también en esta terminal):

```python
import time

from patternstudio.sdk import Client

rule = {
    "ir_version": 3,
    "id": "warm-room",
    "name": "Warm room",
    "partition_by": ["sensor_id"],
    "cooldown_ms": 60_000,
    "pattern": {
        "kind": "window",
        "window": {"type": "sliding", "size_ms": 300_000},
        "field": "temp",
        "agg": "avg",
        "op": ">",
        "value": 26,
    },
}
events = [{"sensor_id": "lab", "temp": 25}, {"sensor_id": "lab", "temp": 29}]

with Client("http://127.0.0.1:8000", "dev-token") as client:
    print(client.explain(rule)["summary"])
    print(len(client.dry_run(rule, events)["matches"]), "alert in the test")
    client.rules.create(rule)
    time.sleep(1)
    client.ingest(events)
    time.sleep(2)
    for alert in client.alerts(rule_id="warm-room")["alerts"]:
        print(alert["rule_name"], alert["partition_key"], alert["details"])
```

[examples/api_quickstart.py](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/examples/api_quickstart.py) es un recorrido más largo.

**Para recibir alertas** en tus programas, pídelas (`GET /v2/alerts`), registra un webhook (en **Ajustes** o con
`POST /v2/webhooks`) o deja abierta la conexión en directo:

```bash
curl -N http://127.0.0.1:8000/v2/alerts/stream -H "Authorization: Bearer dev-token"
```

### 3. Kafka

La API escribe las reglas y los eventos en Kafka. Los workers los leen, se reparten las particiones y escriben las
alertas en un topic. Si un worker se detiene, otro continúa con su estado guardado. Las reglas cambian mientras
llegan eventos: en nuestra prueba, todos los workers tenían el cambio en unos 0,2 s. Tras un fallo, una alerta puede llegar dos veces, con el mismo `match_id`.
En tiempo de procesamiento, una regla cuenta el momento en que Kafka guardó el evento, así que los eventos que esperan
mientras un worker está parado cuentan cuando se guardaron, no cuando se leen.

**Todo con Docker:** un broker, dos workers y la API, accesibles solo desde tu ordenador. Cada conexión con Kafka
lleva TLS y contraseña, y los workers, la API y tus productores entran cada uno con un usuario que solo puede hacer su
parte. El primer arranque construye las imágenes y escribe los certificados y las contraseñas en el directorio
`secrets`, que git ignora. Detén antes el servidor de los primeros pasos, porque los dos usan el puerto 8000. En Git Bash
para Windows, añade `--ssl-no-revoke` a las órdenes curl de abajo, porque esta CA no publica lista de revocación.

<!-- quick-start kafka -->
```bash
mkdir -p secrets
export PATTERNSTUDIO_API_TOKENS=dev-token
docker compose -f docker-compose.runtime.yml up -d --build --wait
```

La API sirve HTTPS con un certificado de su propia CA, `secrets/ca/api-ca.pem`. Crea una regla, envía dos eventos y lee
la alerta:

```bash
curl --cacert secrets/ca/api-ca.pem -X POST https://localhost:8000/v2/rules \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"ir_version": 3, "id": "hot", "name": "Sensor caliente", "severity": "critical",
       "partition_by": ["sensor_id"],
       "pattern": {"kind": "event",
                   "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}'
sleep 5
curl --cacert secrets/ca/api-ca.pem -X POST https://localhost:8000/v2/events \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'
sleep 5
curl --cacert secrets/ca/api-ca.pem https://localhost:8000/v2/alerts -H "Authorization: Bearer dev-token"
```
<!-- /quick-start kafka -->

```powershell
New-Item -ItemType Directory -Force secrets | Out-Null
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
docker compose -f docker-compose.runtime.yml up -d --build --wait
```

La consola está en <https://localhost:8000/ui/>; tu navegador confía en ella cuando importas `secrets/ca/api-ca.pem`. Las
demás órdenes de la [sección anterior](#2-un-servidor) también funcionan aquí, con `https://localhost:8000` y esa CA: el
cliente de Python usa `Client("https://localhost:8000", "dev-token", verify="secrets/ca/api-ca.pem")`. Conserva las
pausas: los workers reciben una regla nueva un momento después de que la API responda, y un evento que llega antes que
la regla no genera ninguna alerta, tampoco más tarde. Las alertas también tardan un momento: si la lista está vacía,
vuelve a pedirlas. Este montaje reparte los eventos por `sensor_id`, así que cada regla necesita `sensor_id` en su
`partition_by`; `PATTERNSTUDIO_API_EVENT_KEY_FIELDS` cambia ese campo. Su topic de eventos admite varios streams, así que
una regla puede combinarlos. Las alertas están también en un topic, que una herramienta de Kafka lee como administrador:

```
docker compose -f docker-compose.runtime.yml run --rm kafka-init kafka-console-consumer.sh --topic patternstudio.alerts --from-beginning --max-messages 1
```

Tus programas en este ordenador llegan a Kafka en `127.0.0.1:29092` con el usuario `producer`, que solo puede escribir
eventos: `secrets/producer.properties` tiene sus credenciales, para `PATTERNSTUDIO_KAFKA_CONFIG_FILE` o para cualquier
cliente basado en librdkafka. [Docker compose](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/runtime.md#docker-compose) da los ajustes de un cliente Java.

Para detenerlo, usa la primera orden; la segunda borra además sus datos. Las dos conservan `secrets`:

```
docker compose -f docker-compose.runtime.yml down
docker compose -f docker-compose.runtime.yml down -v
```

**En varias máquinas:** usa las tres máquinas de `docker-compose.ha.yml`, más abajo. Su perfil `worker` añade workers en
otras máquinas, que entran con un usuario propio. Una partición pasa de una máquina a otra con sus secuencias y ventanas
abiertas.

**Con tu propio Kafka:** crea cuatro topics. Cambia `127.0.0.1:29092` por la dirección de tu broker, y usa
`--replication-factor 3` si tienes tres brokers o más. El topic de eventos guarda el momento en que el broker
almacenó cada evento (`LogAppendTime`).

```
kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --create --topic patternstudio.events --partitions 3 --replication-factor 1 --config message.timestamp.type=LogAppendTime
kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --create --topic patternstudio.alerts --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --create --topic patternstudio.rules --partitions 1 --replication-factor 1 --config cleanup.policy=compact
kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --create --topic patternstudio.state --partitions 6 --replication-factor 1 --config cleanup.policy=compact --config segment.ms=600000 --config segment.bytes=67108864 --config min.cleanable.dirty.ratio=0.1
```

Las reglas y el estado necesitan `cleanup.policy=compact`; sin ella, Kafka los borra al cabo de unos días. Cada worker lo comprueba al
arrancar. El topic de eventos no debe compactarse. Con menos de tres brokers, pon `transaction.state.log.replication.factor=1` y
`transaction.state.log.min.isr=1` en la configuración del broker, porque el estado se guarda en transacciones.

Instala el extra `kafka` (`pip install -e ".[api,sdk,kafka]"`). Después arranca uno o más workers, en las máquinas que quieras, y una sola API:

```bash
python -m patternstudio.runtime worker --bootstrap 127.0.0.1:29092 --events patternstudio.events=default --state-topic patternstudio.state
```

(Los workers de una misma máquina también pueden compartir un directorio: `--state-dir state` en lugar de `--state-topic`.) Un
worker termina cuando algo va mal y no puede repararlo: ejecútalo con algo que lo arranque de nuevo, como systemd o Docker. Con
`--shared-events` en lugar de `--events`, y `--shared-events-topic` en la API, un mismo topic admite varios streams.

En otra terminal:

```bash
export PATTERNSTUDIO_API_TOKENS=dev-token
export PATTERNSTUDIO_API_EVENT_KEY_FIELDS=sensor_id
python -m patternstudio.api serve --bootstrap 127.0.0.1:29092 --db rules-kafka.db
```

```powershell
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
$env:PATTERNSTUDIO_API_EVENT_KEY_FIELDS = "sensor_id"
python -m patternstudio.api serve --bootstrap 127.0.0.1:29092 --db rules-kafka.db
```

Tus productores pueden escribir directamente en el topic de eventos: un objeto JSON por mensaje, con la misma clave
para todos los eventos que una regla agrupa. [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/runtime.md) (en inglés) explica las
claves, el tiempo, TLS y SASL, las métricas y qué pasa cuando algo falla.

### 4. Tres máquinas

`docker-compose.ha.yml` ejecuta en cada una de tres máquinas un broker de Kafka, workers y una API, con TLS,
contraseñas y permisos. Si falla una máquina, las otras siguen y no se pierde nada de lo que confirmaron; si falla una
segunda, todo espera hasta que vuelva una de las dos. Las APIs guardan reglas, versiones, streams y webhooks en el
topic `patternstudio.config` (`serve --config-topic`), así que cualquiera acepta cambios y las demás los tienen un
momento después. Pon un balanceador de carga delante, o da al cliente de Python las tres direcciones:

```python
with Client(["https://node1:8000", "https://node2:8000", "https://node3:8000"], token, verify="ca.pem", timeout_s=40) as client:
    ...
```

`timeout_s=40` es más que los 30 s que estas APIs esperan a que Kafka confirme los eventos (`INGEST_TIMEOUT_S`); con
los 15 s por defecto el cliente podría rendirse antes de saber qué eventos se guardaron.

La guía, desde los certificados hasta una máquina perdida, es
[Three machines](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/high-availability.md) (en inglés).
También explica cómo actualizar desde la 2.0, y cómo pasar del único broker de `docker-compose.runtime.yml` a tres.

## Reglas a partir de lenguaje natural

Es opcional y está desactivado por defecto. Con ello puedes escribir en la consola:

> Tres inicios de sesión fallidos del mismo usuario y después uno correcto, todo en 5 minutos. El campo status
> es failure o success

Después pide cambios: «hazla crítica», «como mucho una alerta cada 10 minutos». Las imágenes de arriba se hicieron
con el sustituto de la demostración, que responde con una regla fija, no con un modelo. Nombra los campos de tus
eventos, porque el modelo no los conoce. **Lee la explicación antes de guardar**: el modelo puede entenderte mal.
Nunca guarda ni activa una regla por sí solo.

Usa Google Gemini y necesita tu propia clave de API. Tu frase, y la regla que quieres cambiar, se envían a Google.

```bash
pip install -e ".[api,sdk,ai]"
export PATTERNSTUDIO_API_TOKENS=dev-token
export PATTERNSTUDIO_API_AI_PROVIDER=gemini
export GEMINI_API_KEY=your-key
python -m patternstudio.api serve --embedded --db rules.db
```

```powershell
pip install -e ".[api,sdk,ai]"
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
$env:PATTERNSTUDIO_API_AI_PROVIDER = "gemini"
$env:GEMINI_API_KEY = "your-key"
python -m patternstudio.api serve --embedded --db rules.db
```

Lo mismo desde Python:

```python
from patternstudio.sdk import Client

with Client("http://127.0.0.1:8000", "dev-token") as client:
    answer = client.ai_generate("alert when the temp of a sensor_id is above 80 twice in one minute")
    print(answer["valid"], answer["rule"])
```

El modelo por defecto, `gemini-3.5-flash-lite`, se ha probado a mano con unas pocas frases en inglés y español. No se ha
medido cuántas veces acierta. Se pueden añadir otros proveedores con código; consulta
[AI generation](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/api.md#ai-generation).

## Configuración

El servidor se configura con variables de entorno. Las más usadas:

| Variable | Por defecto | Qué hace |
|---|---|---|
| `PATTERNSTUDIO_API_TOKENS` | ninguno | los tokens aceptados, separados por comas: `nombre:permiso+permiso:secreto`, o un token sin `:`, que lo puede todo. Sin ninguno se rechaza toda petición de datos |
| `PATTERNSTUDIO_API_DB` | en memoria | el fichero de las reglas, como `--db` |
| `PATTERNSTUDIO_API_CONSOLE` | `true` | `false` desactiva la consola web |
| `PATTERNSTUDIO_API_AI_PROVIDER`, `GEMINI_API_KEY` | ninguno | `gemini` y tu clave, para las reglas a partir de lenguaje natural |
| `PATTERNSTUDIO_API_AI_MODEL` | `gemini-3.5-flash-lite` | el modelo de Gemini |
| `PATTERNSTUDIO_API_EVENT_KEY_FIELDS` | ninguno | con Kafka: los campos que forman la clave del mensaje. El fichero de compose usa `sensor_id` |
| `PATTERNSTUDIO_API_INGEST_TIMEOUT_S` | `10` | con Kafka: cuánto espera una petición a que el broker confirme sus eventos |
| `PATTERNSTUDIO_API_STATE_TTL_MS` | nunca | con un servidor: olvida las claves sin eventos durante este tiempo. Defínelo si no dejan de llegar claves nuevas y alguna secuencia no tiene `within_ms` |
| `PATTERNSTUDIO_API_CORS` | ninguno | orígenes web que pueden llamar a la API |
| `PATTERNSTUDIO_KAFKA_*` | ninguno | cómo conectar con Kafka: TLS, usuario, contraseña |

`serve` admite además `--host` (`127.0.0.1`), `--port` (`8000`), `--tls-cert FICHERO --tls-key FICHERO` o
`--tls-self-signed` para servir HTTPS, y `--config-topic` para [varias instancias](#4-tres-máquinas). En una dirección
que no es de loopback, `0.0.0.0` incluida, solo sirve HTTPS, salvo que `--insecure-http` indique que un proxy delante
termina TLS. Todas las opciones están en `--help`:

```
python -m patternstudio.api serve --help
python -m patternstudio.runtime worker --help
```

Todas las variables y los límites están en [docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/api.md#limits). Para un uso real, usa un token largo y
aleatorio:

```
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

## Límites y seguridad

- **Acceso.** Un token tiene permisos por ruta (`read`, `ingest`, `write`, `metrics`, `admin`); no hay usuarios ni
  permisos por regla. El servidor escucha en `127.0.0.1` con HTTP sin cifrar. En otra dirección necesita un
  certificado (`--tls-cert` o `--tls-self-signed`), o `--insecure-http` detrás de un proxy inverso con TLS. Todos los listeners de Kafka de `docker-compose.runtime.yml` y de las tres máquinas tienen
  TLS, contraseñas y permisos.
- **Memoria.** Con un solo servidor, las alertas recientes, los webhooks y las ventanas y secuencias abiertas se pierden
  cuando se detiene. Con Kafka, las alertas quedan en su topic y los workers guardan su estado; con `--config-topic`,
  los webhooks también sobreviven a un reinicio.
- **Al menos una vez.** Tras un fallo, una alerta puede llegar dos veces, con el mismo `match_id`, y un cliente que
  vuelve a enviar eventos tras un resultado desconocido puede guardarlos dos veces.
- **Tiempo.** Salvo que la regla diga otra cosa, cuenta el momento en que llega el evento, no su `timestamp`: con Kafka,
  el momento en que el broker lo guardó; con un servidor, el reloj del servidor. Los eventos antiguos enviados ahora
  cuentan como actuales. Para probar una regla con eventos pasados, usa la página de prueba o una simulación (dry-run).
  Con Kafka cuentan los relojes de los brokers: mantenlos en hora con NTP.
- **Kafka.** Una regla no puede combinar dos topics, y su `partition_by` tiene que incluir los campos de la clave del
  mensaje. Para combinar streams, ponlos en un mismo topic de eventos compartido. La API rechaza las reglas que no
  pueden funcionar.
- **Secuencias.** Una secuencia con un paso que se repite sin máximo guarda hasta 200 eventos (es configurable). Si es más
  larga se pierde, y queda anotado en el registro (log).
- **Las expresiones regulares** que podrían tardar demasiado se rechazan y, a veces, también alguna inofensiva.
- **Estado.** Un worker guarda en memoria lo que está abierto a la vez: cerca de 1 KB por clave en una ventana pequeña y 2,5 KB por
  secuencia abierta. En [Capacity](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/runtime.md#capacity) (en inglés) se explica cuánto cabe.
- **Velocidad.** En una máquina con Windows, que además generaba la carga, cada modo de servidor aceptó unos 20 000
  eventos por segundo con cinco reglas sencillas. En [docs/load-test.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/load-test.md) están el método y lo
  que esa prueba no demuestra.

## Documentación

En inglés:

- [docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/api.md): la API, sus límites, la seguridad y el cliente de Python
- [docs/api/openapi.json](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/api/openapi.json): todas las rutas y sus datos
- [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/runtime.md): los workers de Kafka, el tiempo y lo que no está verificado
- [docs/high-availability.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/docs/high-availability.md): tres máquinas, la actualización desde la 2.0 y el paso a tres brokers
- [CHANGELOG.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/CHANGELOG.md): qué ha cambiado, y qué hacer antes de actualizar
- [CONTRIBUTING.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/CONTRIBUTING.md): instalación para desarrollar, pruebas y el código de la consola
- [SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/SECURITY.md): cómo avisar de un problema y qué no está protegido

## Versión 1

La versión 1 funcionaba sobre Apache Flink y ya no se desarrolla: su código está en la etiqueta [`v1.0.0`](https://github.com/JesusRosaB/PatternStudio/tree/v1.0.0).
Desde la 3.0 este repositorio no tiene código de la versión 1, y el servidor no lee reglas en su formato.

## Contacto

Preguntas e ideas: [Discussions](https://github.com/JesusRosaB/PatternStudio/discussions). Errores:
[Issues](https://github.com/JesusRosaB/PatternStudio/issues). Problemas de seguridad:
[SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/SECURITY.md).

## Licencia

MIT. Consulta [LICENSE](https://github.com/JesusRosaB/PatternStudio/blob/v2.1.0/LICENSE).
