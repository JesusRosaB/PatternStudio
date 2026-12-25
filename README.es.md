# PatternStudio

Español | [English](https://github.com/JesusRosaB/PatternStudio/blob/master/README.md)

PatternStudio detecta patrones en flujos de eventos: un umbral, un cálculo sobre una ventana de tiempo,
«A y después B en 10 minutos», «un pedido sin su pago». El patrón se describe con una regla en JSON y se
despliega mientras llegan los eventos. Está escrito solo en Python y no necesita Java, Flink ni Spark.

Puede funcionar de tres formas, con las mismas reglas y el mismo motor:

- **como biblioteca**, dentro de tu propio programa;
- **como un único servidor**, con una API HTTP que analiza los eventos en su propio proceso;
- **sobre Kafka**, con varios workers y la API por delante.

> **Estado: versión preliminar, 2.0.0.dev0.** Se ha probado en una sola máquina y con un único broker de
> Kafka. Lee [lo que no está verificado](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md#what-is-not-verified) (en inglés) antes de usarlo en
> producción. La versión 1, basada en Flink, está en [Versión 1 (Flink)](#versión-1-flink).

## Instalación

Python 3.12 o posterior. El paquete todavía no está en PyPI, así que se instala desde un clon:

```bash
git clone https://github.com/JesusRosaB/PatternStudio.git
cd PatternStudio
python -m venv .venv
source .venv/bin/activate        # PowerShell: .venv\Scripts\Activate.ps1
pip install -e ".[api,sdk]"
```

Cuando se publique bastará con `pip install "patternstudio[api,sdk]"`. No quites las comillas: en algunas
shells, como zsh, los corchetes tienen un significado propio.

| Extra | Añade |
|---|---|
| (ninguno) | el motor y el modelo de reglas, para usarlo como biblioteca |
| `api` | el servidor HTTP |
| `sdk` | el cliente de Python |
| `kafka` | los workers, y la API por delante de Kafka |
| `ai` | reglas a partir de lenguaje natural |
| `dev` | pruebas, linter y comprobador de tipos |

## Primeros pasos

Arranca un servidor que analiza los eventos en su propio proceso. El token es una contraseña que eliges tú.

```bash
export PATTERNSTUDIO_API_TOKENS=dev-token
python -m patternstudio.api serve --embedded
```

```powershell
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
python -m patternstudio.api serve --embedded
```

Sin `--db rules.db`, las reglas se pierden cuando el servidor se detiene.

### Con curl

En otra terminal, crea una regla, envía dos eventos y lee la alerta:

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

### Con PowerShell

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

### Con el cliente de Python

```python
from patternstudio.sdk import Client

rule = {
    "ir_version": 2,
    "id": "two-hot",
    "name": "Two hot readings within a minute",
    "partition_by": ["sensor_id"],
    "pattern": {
        "kind": "sequence",
        "within_ms": 60_000,
        "steps": [
            {
                "event": {
                    "kind": "event",
                    "alias": "hot",
                    "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
                },
                "quantifier": {"min": 2, "max": 2},
            }
        ],
    },
}

with Client("http://127.0.0.1:8000", "dev-token") as client:
    print(client.explain(rule)["summary"])
    client.rules.create(rule)
    client.ingest([{"sensor_id": "s1", "temp": 85}, {"sensor_id": "s1", "temp": 91}])
    for alert in client.alerts(rule_id="two-hot")["alerts"]:
        print(alert["rule_id"], alert["partition_key"], alert["events"])
```

[examples/api_quickstart.py](https://github.com/JesusRosaB/PatternStudio/blob/master/examples/api_quickstart.py) es un recorrido más largo, con validación y
simulación. [examples/embedded_library.py](https://github.com/JesusRosaB/PatternStudio/blob/master/examples/embedded_library.py) analiza eventos sin servidor.

## Qué puede expresar una regla

| | |
|---|---|
| Condiciones | `>`, `<`, `>=`, `<=`, `==`, `!=`, `between`, `in`, `contains`, `starts_with`, `ends_with`, `regex`, `exists`, combinadas con `and`, `or`, `not` |
| Ventanas | fijas (`tumbling`), deslizantes (`sliding`) y de sesión (`session`), por tiempo |
| Agregados | `avg`, `sum`, `min`, `max`, `count`, `stddev`, `variance`, `p50`, `p90`, `p95`, `p99`, `rate`, `delta`, `first`, `last`, `distinct_count` |
| Secuencias | pasos en orden dentro de un tiempo, pasos repetidos, pasos que **no** deben ocurrir y comparaciones con un paso anterior |
| Combinaciones | `all_of` y `any_of` |
| Salida | una gravedad, los eventos que coincidieron y un tiempo mínimo entre alertas |

`partition_by` mantiene un estado separado para cada sensor, usuario o pedido. Además, la API guarda las
versiones de cada regla, la explica con palabras (en inglés o en español) y la prueba con eventos pasados.
Las reglas con el formato de la v1 se aceptan y se convierten;
[docs/v1-compat-notes.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/v1-compat-notes.md) enumera las diferencias.

## Reglas a partir de lenguaje natural

Es opcional. El servidor envía el texto a Google Gemini y devuelve una regla con su explicación. Nunca
despliega la regla: lee la explicación y después créala. Instala el extra y define tu propia clave de API
antes de arrancar el servidor:

```bash
pip install -e ".[api,sdk,ai]"
export PATTERNSTUDIO_API_AI_PROVIDER=gemini
export GEMINI_API_KEY=...            # PowerShell: $env:GEMINI_API_KEY = "..."
python -m patternstudio.api serve --embedded
```

```python
from patternstudio.sdk import Client

with Client("http://127.0.0.1:8000", "dev-token") as client:
    answer = client.ai_generate("alert when a sensor is above 80 degrees twice in one minute")
    print(answer["valid"], answer["rule"])
```

El modelo por defecto, `gemini-3.5-flash-lite`, se ha probado contra el servicio real con siete frases en
inglés y español. Es una comprobación, no una medida de cuántas veces acierta. Consulta
[AI generation](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md#ai-generation).

## Arquitectura

```mermaid
flowchart LR
    C["SDK or any HTTP client"] --> API["API: rules, events, alerts"]
    API -->|embedded mode| E1["engine in the API process"]
    API -->|Kafka mode| K[("Kafka: events, rules, alerts")]
    P["other producers"] --> K
    K <--> W["workers, one engine per partition"]
    W --> S[("state snapshots")]
```

| Parte | Qué hace |
|---|---|
| `patternstudio.ir` | el modelo de reglas y su validación |
| `patternstudio.engine` | analiza los eventos; no tiene entrada, salida ni reloj propios |
| `patternstudio.runtime` | los workers: particiones, copias del estado y recuperación. Cada alerta se entrega al menos una vez, con un `match_id` estable para descartar las repetidas |
| `patternstudio.api` | el servidor HTTP, el almacén de reglas, las alertas en directo, los webhooks y las métricas |
| `patternstudio.sdk` | el cliente de Python |
| `patternstudio.nl` | reglas a partir de texto, y reglas explicadas con palabras |

Para probar el modo Kafka con Docker (un broker, dos workers y la API, solo en `127.0.0.1`):

```bash
export PATTERNSTUDIO_API_TOKENS=dev-token
docker compose -f docker-compose.runtime.yml up -d --build
```

En una máquina con Windows, que también ejecutaba el generador de carga, cada modo aceptó unos 20 000
eventos por segundo con cinco reglas sencillas. En [docs/load-test.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/load-test.md) están el método y
lo que esa prueba no demuestra.

## Límites y seguridad

- **Tiempo.** Salvo que se indique otra cosa, las reglas usan *tiempo de proceso*: las ventanas y las
  secuencias siguen el momento en que se procesa el evento, no su
  `timestamp`. Los eventos antiguos que se envían ahora cuentan como actuales. Para probar con eventos
  pasados usa una simulación (dry-run), o el tiempo de evento en workers de Kafka.
- **Relojes adelantados.** Se rechaza un evento fechado más de una hora en el futuro.
- **Secuencias largas.** Una secuencia con un paso que se repite sin máximo guarda como máximo 200 eventos
  (es configurable). Si necesita más, se pierde y queda anotado en el registro (log).
- **Kafka.** Todos los eventos que una regla agrupa necesitan la misma clave de mensaje y el mismo topic.
  La API rechaza las reglas que no pueden funcionar, como una secuencia sobre dos flujos.
- **Las expresiones regulares** se comprueban antes de guardar una regla. Se rechazan las que podrían
  tardar demasiado y, a veces, también alguna inofensiva.
- **Acceso.** Todas las peticiones salvo la comprobación de estado necesitan un token, y cualquier token
  permite hacerlo todo. El servidor no usa TLS y escucha en `127.0.0.1`. Pon un proxy inverso por delante
  antes de exponerlo. Las conexiones con Kafka pueden usar TLS y SASL.
- **Solo en memoria.** Las alertas y los webhooks se pierden cuando la API se detiene. En modo embebido,
  también el estado de las ventanas y secuencias abiertas.

En [docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md) están todos los límites y cómo cambiarlos.

## Documentación

En inglés:

- [docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md): la API, sus límites, la seguridad y el cliente
- [docs/api/openapi.json](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api/openapi.json): todas las rutas y sus datos
- [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/runtime.md): los workers de Kafka
- [docs/load-test.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/load-test.md): rendimiento y latencia medidos
- [CHANGELOG.md](https://github.com/JesusRosaB/PatternStudio/blob/master/CHANGELOG.md): los cambios desde la v1
- [CONTRIBUTING.md](https://github.com/JesusRosaB/PatternStudio/blob/master/CONTRIBUTING.md) y [SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/master/SECURITY.md)

## Versión 1 (Flink)

La versión 1 funcionaba sobre Apache Flink y tenía una interfaz web. Ya no se desarrolla. Usa la etiqueta
[`v1.0.0`](https://github.com/JesusRosaB/PatternStudio/tree/v1.0.0), cuyo README la explica. Su código sigue
en este repositorio (`api/`, `flink_job/`, `frontend/` y los demás ficheros `docker-compose*.yml`); la
interfaz web solo funciona con ella, no con la API v2.

## Contacto

Preguntas e ideas: [Discussions](https://github.com/JesusRosaB/PatternStudio/discussions). Errores:
[Issues](https://github.com/JesusRosaB/PatternStudio/issues). Problemas de seguridad:
[SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/master/SECURITY.md).

## Licencia

MIT. Consulta [LICENSE](https://github.com/JesusRosaB/PatternStudio/blob/master/LICENSE).
