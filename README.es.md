# PatternStudio

Español | [English](https://github.com/JesusRosaB/PatternStudio/blob/master/README.md)

PatternStudio vigila flujos de eventos y avisa cuando aparece un patrón: un valor demasiado alto, una media
de cinco minutos, «tres inicios de sesión fallidos y después uno correcto», «un pedido que nadie ha pagado».
El patrón se escribe como una regla, en una consola web o en JSON, y se puede cambiar mientras llegan los
eventos. Está escrito en Python y no necesita Java, Flink ni Spark.

![El editor de reglas: una regla creada a partir de una frase, su diagrama y lo que hace explicado con palabras](docs/images/editor.png)

Se puede usar de tres formas, con las mismas reglas y el mismo motor:

| | Qué se ejecuta | Para qué sirve |
|---|---|---|
| [**Biblioteca**](#1-biblioteca-dentro-de-tu-programa) | el motor, dentro de tu programa | añadir reglas a una aplicación en Python |
| [**Un servidor**](#2-un-servidor) | la consola web, la API HTTP y el motor en un solo proceso | probarlo, una sola máquina |
| [**Kafka**](#3-kafka) | la consola y la API por delante de Kafka, y varios workers, en una o más máquinas | más carga, eventos que ya están en Kafka |

> **Estado: versión preliminar, 2.0.0.dev0.** Solo se ha ejecutado en un ordenador cada vez, con un broker de
> Kafka y con tres; los workers en varias máquinas se probaron como contenedores separados. Lee [lo que no está verificado](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md#what-is-not-verified) (en inglés) antes de usarlo en
> producción.

**Contenido:** [Primeros pasos](#primeros-pasos) · [La consola web](#la-consola-web) ·
[Qué puede expresar una regla](#qué-puede-expresar-una-regla) · [Modos de uso](#modos-de-uso) ·
[Reglas a partir de lenguaje natural](#reglas-a-partir-de-lenguaje-natural) · [Configuración](#configuración) ·
[Límites y seguridad](#límites-y-seguridad) · [Documentación](#documentación)

## Primeros pasos

Necesitas Python 3.12 o posterior y Git. El paquete todavía no está en PyPI, así que se instala desde un clon.

**1. Instala.** En Linux o macOS:

```bash
git clone https://github.com/JesusRosaB/PatternStudio.git
cd PatternStudio
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[api,sdk]"
```

En Windows, con PowerShell:

```powershell
git clone https://github.com/JesusRosaB/PatternStudio.git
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

**¿Solo quieres echar un vistazo?** Esto arranca una demostración con dos reglas de ejemplo, en memoria, en
<http://127.0.0.1:8010/ui/>. El token es `demo-token`. Su asistente es un sustituto que solo conoce una regla;
no se llama a ningún modelo de IA.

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

![La misma regla en bloques: dos pasos, cada uno con sus condiciones](docs/images/editor-blocks.png)

**Probar.** Prueba una regla con eventos que pegas tú, o con un ejemplo que escribe la consola.

![La página de prueba: cuatro eventos a la izquierda y la alerta que provocan a la derecha](docs/images/test.png)

**Alertas.** Aparecen en el momento, con los eventos que las causaron. Se filtran por regla o por gravedad.

![La página de alertas, conectada en directo, con una alerta abierta](docs/images/alerts.png)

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

Este es el pedido sin pago, en JSON:

```json
{
  "ir_version": 2,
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

```mermaid
flowchart LR
    C["Web console, Python client, any HTTP client"] --> API["API: rules, events, alerts"]
    API -->|one server| E1["engine in the API process"]
    API -->|Kafka| K[("Kafka: events, rules, alerts")]
    P["your producers"] --> K
    K <--> W["workers, one engine per partition"]
    W --> S[("state snapshots")]
```

Instala lo que necesite tu modo. No quites las comillas: en algunas shells los corchetes tienen un significado
propio.

| Modo | Orden, dentro del clon |
|---|---|
| Biblioteca | `pip install -e .` |
| Un servidor y el cliente de Python | `pip install -e ".[api,sdk]"` |
| Kafka | `pip install -e ".[api,sdk,kafka]"`, o solo Docker |
| Reglas a partir de lenguaje natural | añade `ai`: `pip install -e ".[api,sdk,ai]"` |

### 1. Biblioteca, dentro de tu programa

Tú pasas los eventos y la hora; el motor devuelve las coincidencias. Sin servidor, sin ficheros y sin red.

```python
from patternstudio import Engine, Rule

rule = Rule.model_validate({
    "ir_version": 2,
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
[examples/embedded_library.py](https://github.com/JesusRosaB/PatternStudio/blob/master/examples/embedded_library.py):

```
python examples/embedded_library.py
```

### 2. Un servidor

Arráncalo como en los [primeros pasos](#primeros-pasos). Además de la consola, tiene una API HTTP y un cliente de
Python. Ejecuta esto en otra terminal mientras el servidor está en marcha.

**Con curl:** crea una regla, envía dos eventos y lee la alerta.

```bash
curl -X POST http://127.0.0.1:8000/v2/rules \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"ir_version": 2, "id": "hot", "name": "Hot sensor", "severity": "critical",
       "partition_by": ["sensor_id"],
       "pattern": {"kind": "event",
                   "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}'

curl -X POST http://127.0.0.1:8000/v2/events \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'

curl http://127.0.0.1:8000/v2/alerts -H "Authorization: Bearer dev-token"
```

**Con PowerShell:**

```powershell
$api = "http://127.0.0.1:8000/v2"
$auth = @{ Authorization = "Bearer dev-token" }

$rule = @'
{"ir_version": 2, "id": "hot-ps", "name": "Hot sensor (PowerShell)", "severity": "critical",
 "partition_by": ["sensor_id"],
 "pattern": {"kind": "event",
             "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}
'@
Invoke-RestMethod "$api/rules" -Method Post -Headers $auth -ContentType "application/json" -Body $rule

$events = '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'
Invoke-RestMethod "$api/events" -Method Post -Headers $auth -ContentType "application/json" -Body $events

(Invoke-RestMethod "$api/alerts" -Headers $auth).alerts
```

**Con el cliente de Python** (activa el entorno también en esta terminal):

```python
from patternstudio.sdk import Client

rule = {
    "ir_version": 2,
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
    client.ingest(events)
    for alert in client.alerts(rule_id="warm-room")["alerts"]:
        print(alert["rule_name"], alert["partition_key"], alert["details"])
```

[examples/api_quickstart.py](https://github.com/JesusRosaB/PatternStudio/blob/master/examples/api_quickstart.py) es un recorrido más largo.

**Para recibir alertas** en tus programas, pídelas (`GET /v2/alerts`), registra un webhook (en **Ajustes** o con
`POST /v2/webhooks`) o deja abierta la conexión en directo:

```bash
curl -N http://127.0.0.1:8000/v2/alerts/stream -H "Authorization: Bearer dev-token"
```

### 3. Kafka

La API escribe las reglas y los eventos en Kafka. Los workers los leen, se reparten las particiones y escriben las
alertas en un topic. Si un worker se detiene, otro continúa con su estado guardado. Las reglas cambian mientras
llegan eventos: en nuestra prueba, todos los workers tenían el cambio en unos 0,2 s. Tras un fallo, una alerta puede llegar dos veces, con el mismo `match_id`.

**Todo con Docker:** un broker, dos workers y la API, accesibles solo desde tu ordenador. Detén antes el servidor
de los primeros pasos, porque los dos usan el puerto 8000. El primer arranque construye las imágenes.

```bash
export PATTERNSTUDIO_API_TOKENS=dev-token
docker compose -f docker-compose.runtime.yml up -d --build
```

```powershell
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
docker compose -f docker-compose.runtime.yml up -d --build
```

La consola está en <http://127.0.0.1:8000/ui/>, y las órdenes de la [sección anterior](#2-un-servidor) también
funcionan aquí. Las alertas llegan un momento más tarde que con un solo servidor: si la lista está vacía, vuelve a
pedirla. Este montaje reparte los eventos por `sensor_id`, así que cada regla necesita `sensor_id` en su
`partition_by`; `PATTERNSTUDIO_API_EVENT_KEY_FIELDS` cambia ese campo. Las alertas están también en un topic:

```
docker compose -f docker-compose.runtime.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic patternstudio.alerts --from-beginning --max-messages 1
```

Para detenerlo, usa la primera orden; la segunda borra además sus datos:

```
docker compose -f docker-compose.runtime.yml down
docker compose -f docker-compose.runtime.yml down -v
```

**En varias máquinas:** `docker-compose.cluster.yml` abre Kafka en la primera máquina, con TLS y contraseña, y
`docker-compose.worker.yml` ejecuta workers en las demás. Una partición pasa de una máquina a otra con sus
secuencias y ventanas abiertas. Los pasos están en
[Workers on several machines](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/runtime.md#workers-on-several-machines) (en inglés).

**Con tu propio Kafka:** crea los topics `patternstudio.events`, `patternstudio.alerts` y `patternstudio.rules` (una
partición, `cleanup.policy=compact`) e instala el extra `kafka`. Después arranca uno o más workers, todos con
el mismo directorio de estado (o con `--state-topic`, si están en varias máquinas), y una sola API. Cambia `127.0.0.1:29092` por la dirección de tu broker.

```bash
python -m patternstudio.runtime worker --bootstrap 127.0.0.1:29092 --events patternstudio.events=default --state-dir state
```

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
para todos los eventos que una regla agrupa. [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/runtime.md) (en inglés) explica las
claves, el tiempo de evento, TLS y SASL, las métricas y qué pasa cuando algo falla.

## Reglas a partir de lenguaje natural

Es opcional y está desactivado por defecto. Con ello puedes escribir en la consola:

> Tres inicios de sesión fallidos del mismo usuario y después uno correcto, todo en 5 minutos. El campo status
> es failure o success

La regla de las imágenes salió de esta misma frase, en inglés. Después pide cambios: «hazla crítica», «como mucho
una alerta cada 10 minutos». Nombra los campos de tus eventos, porque el modelo no los conoce. **Lee la explicación
antes de guardar**: el modelo puede entenderte mal. Nunca guarda ni activa una regla por sí solo.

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
[AI generation](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md#ai-generation).

## Configuración

El servidor se configura con variables de entorno. Las más usadas:

| Variable | Por defecto | Qué hace |
|---|---|---|
| `PATTERNSTUDIO_API_TOKENS` | ninguno | los tokens aceptados, separados por comas. Sin ninguno se rechaza toda petición de datos |
| `PATTERNSTUDIO_API_DB` | en memoria | el fichero de las reglas, como `--db` |
| `PATTERNSTUDIO_API_CONSOLE` | `true` | `false` desactiva la consola web |
| `PATTERNSTUDIO_API_AI_PROVIDER`, `GEMINI_API_KEY` | ninguno | `gemini` y tu clave, para las reglas a partir de lenguaje natural |
| `PATTERNSTUDIO_API_AI_MODEL` | `gemini-3.5-flash-lite` | el modelo de Gemini |
| `PATTERNSTUDIO_API_EVENT_KEY_FIELDS` | ninguno | con Kafka: los campos que forman la clave del mensaje. El fichero de compose usa `sensor_id` |
| `PATTERNSTUDIO_API_STATE_TTL_MS` | nunca | con un servidor: olvida las claves sin eventos durante este tiempo. Defínelo si no dejan de llegar claves nuevas |
| `PATTERNSTUDIO_API_CORS` | ninguno | orígenes web que pueden llamar a la API |
| `PATTERNSTUDIO_KAFKA_*` | ninguno | cómo conectar con Kafka: TLS, usuario, contraseña |

`serve` admite además `--host` (`127.0.0.1`) y `--port` (`8000`). Todas las opciones están en `--help`:

```
python -m patternstudio.api serve --help
python -m patternstudio.runtime worker --help
```

Todas las variables y los límites están en [docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md#limits). Para un uso real, usa un token largo y
aleatorio:

```
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

## Límites y seguridad

- **Acceso.** Cualquier token permite hacerlo todo; no hay roles. El servidor no usa TLS y escucha en `127.0.0.1`.
  Pon un proxy inverso con TLS por delante antes de que otros puedan llegar a él. El broker de Kafka del fichero de
  compose no tiene contraseña.
- **Solo en memoria.** Las alertas recientes y los webhooks se pierden cuando la API se detiene. Con un solo servidor,
  también las ventanas y secuencias abiertas. Con Kafka, las alertas quedan en su topic y los workers guardan su estado.
- **Tiempo.** Salvo que la regla diga otra cosa, cuenta el momento en que se procesa el evento, no su
  `timestamp`. Los eventos antiguos enviados ahora cuentan como actuales. Para probar una regla con eventos pasados, usa
  la página de prueba o una simulación (dry-run).
- **Kafka.** Una regla no puede combinar dos topics, y su `partition_by` tiene que incluir los campos de la clave del
  mensaje. La API rechaza las reglas que no pueden funcionar.
- **Secuencias.** Una secuencia con un paso que se repite sin máximo guarda hasta 200 eventos (es configurable). Si es más
  larga se pierde, y queda anotado en el registro (log).
- **Las expresiones regulares** que podrían tardar demasiado se rechazan y, a veces, también alguna inofensiva.
- **Velocidad.** En una máquina con Windows, que además generaba la carga, cada modo de servidor aceptó unos 20 000
  eventos por segundo con cinco reglas sencillas. En [docs/load-test.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/load-test.md) están el método y lo
  que esa prueba no demuestra.

## Documentación

En inglés:

- [docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md): la API, sus límites, la seguridad y el cliente de Python
- [docs/api/openapi.json](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api/openapi.json): todas las rutas y sus datos
- [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/runtime.md): los workers de Kafka
- [CHANGELOG.md](https://github.com/JesusRosaB/PatternStudio/blob/master/CHANGELOG.md): los cambios desde la v1
- [CONTRIBUTING.md](https://github.com/JesusRosaB/PatternStudio/blob/master/CONTRIBUTING.md): instalación para desarrollar, pruebas y el código de la consola
- [SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/master/SECURITY.md): cómo avisar de un problema y qué no está protegido

## Versión 1 (Flink)

La versión 1 funcionaba sobre Apache Flink y ya no se desarrolla. Usa la etiqueta
[`v1.0.0`](https://github.com/JesusRosaB/PatternStudio/tree/v1.0.0). Su código sigue aquí (`api/`, `flink_job/`, `frontend/` y los
demás ficheros de compose) y no funciona con el servidor v2. La API v2 acepta la mayoría de las reglas de la v1 y las
convierte: [docs/v1-compat-notes.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/v1-compat-notes.md).

## Contacto

Preguntas e ideas: [Discussions](https://github.com/JesusRosaB/PatternStudio/discussions). Errores:
[Issues](https://github.com/JesusRosaB/PatternStudio/issues). Problemas de seguridad:
[SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/master/SECURITY.md).

## Licencia

MIT. Consulta [LICENSE](https://github.com/JesusRosaB/PatternStudio/blob/master/LICENSE).
