# Plan maestro — Prueba técnica Quipux

**Procesamiento de eventos sísmicos en tiempo real · MongoDB + Airflow + FastAPI + Docker**

Este documento es la guía maestra de la prueba. Vive en la raíz del repositorio y se ejecuta fase por fase con Claude Code. Cada fase tiene entregable, criterio de aceptación, prompt sugerido y mensaje de commit.

---

## 1. Resumen y estrategia de evaluación

El objetivo declarado es consumir eventos del feed público de USGS, procesarlos en (near) tiempo real, persistirlos en MongoDB y generar reportes periódicos con Airflow, exponiendo todo vía FastAPI y ejecutándose con `docker compose up`.

Lo que el documento de la prueba dice que se evalúa (sección 6): separación de responsabilidades, modularización, mantenibilidad, escalabilidad y aplicación de principios SOLID. Además piden justificar las decisiones de modelado de datos y de índices (sección 3.3).

Traducción a estrategia ganadora:

1. **El núcleo debe estar impecable y correr a la primera con `docker compose up`.** Un núcleo sólido vale más que muchos bonos a medias.
2. **Las decisiones deben estar justificadas por escrito** (en el README y en docstrings). Evalúan criterio, no solo que funcione.
3. **Subir de nivel por bonificaciones en orden de retorno:** L1 (casi gratis) → L2 (observabilidad) → L3 (event-driven, ya viene en la arquitectura) → L4 (diseño analítico, principalmente como propuesta + un export real de Parquet).
4. **Los entregables formales cuentan** (sección 10): repo Git, README, Docker Compose funcional, código, colección Postman, diagrama de arquitectura.

### Priorización según tu tiempo

- **Mínimo aprobatorio fuerte:** Fases 0–5 + Fase 10 (calidad/entregables).
- **Recomendado para destacar:** + Fases 6 (L1) y 8 (L3, ya casi gratis por la arquitectura).
- **Para impresionar:** + Fase 7 (L2 observabilidad) y Fase 9 (L4 diseño + export Parquet).

---

## 2. Decisiones técnicas clave (con justificación)

| Tema | Decisión | Justificación |
|---|---|---|
| Base de datos | **MongoDB** | Documentos flexibles para eventos heterogéneos; alta tasa de escritura para streaming; `upsert` por `event_id` resuelve dedup nativamente; los documentos de métricas por ventana mapean 1:1 a un documento; el *aggregation framework* genera reportes; escalable horizontalmente (sharding) para volumen histórico. |
| Driver Mongo (app) | **Motor (async)** | FastAPI e ingesta son async; Motor evita bloquear el event loop y reutiliza un único pool de conexiones por proceso. |
| Driver Mongo (Airflow) | **PyMongo (sync)** | Las tareas de Airflow son síncronas; PyMongo es lo simple y correcto ahí. |
| Bus de eventos | **Redis Streams** | Cumple el bono L3 ("procesamiento orientado a eventos") con consumer groups, replay y *backpressure*, sin la complejidad operativa de Kafka. Reutiliza el Redis de caché. Kafka queda documentado como ruta de escalado. |
| Cálculo de métricas | **Incremental y atómico** (`$inc`/`$max`/`$min`) por ventana horaria | "Tiempo real" real: no recalcula toda la colección por evento. Se guarda `sum_magnitude` + `earthquake_count` y el promedio se deriva en lectura para evitar *drift* de floats y condiciones de carrera. |
| Programación de ingesta | **Servicio dedicado** (loop asyncio cada 3 min) | El poll de 3 min es responsabilidad de un servicio independiente; Airflow queda para orquestación batch (reporte horario). Separación de responsabilidades clara. |
| Acceso a datos | **Patrón Repository + inyección de dependencias** | Argumento SOLID más visible (DIP): los servicios dependen de interfaces, no de Mongo. Habilita tests con dobles y permite cambiar el almacén sin tocar lógica. |
| Deduplicación | **Índice único en `event_id` + upsert** | USGS reenvía la última hora en cada poll y *actualiza* eventos (revisión de magnitud). El upsert maneja duplicados y revisiones en una sola operación; `upsertedId` indica si el evento es nuevo (se publica al bus). |
| Configuración | **pydantic-settings + variables de entorno** | Sin credenciales hardcodeadas (requisito sección 7); validación de config al arrancar; un único punto de verdad. |
| Logging | **structlog (JSON)** | Bono L1 "logging estructurado"; logs con contexto (`event_id`, servicio, `run_id`) y listos para agregadores. |
| Caché | **Redis cache-aside** en `/metrics` y `/reports` | Bono L1 "estrategias de caché" y "gestión eficiente de conexiones". TTL corto (30–60 s) para lecturas calientes. |
| Validación API | **Pydantic v2** en request y response | Requisito explícito + bono L1; valida parámetros de query y serializa salidas de forma consistente. |

---

## 3. Stack tecnológico definitivo

- **Lenguaje:** Python 3.12
- **API:** FastAPI + Uvicorn
- **Validación/config:** Pydantic v2 + pydantic-settings
- **Mongo:** Motor (app async) / PyMongo (Airflow sync)
- **Bus + caché:** Redis 7 (Streams + cache-aside)
- **Orquestación:** Apache Airflow 2.x (LocalExecutor, metadatos en Postgres)
- **Logging:** structlog
- **Observabilidad (L2):** prometheus-fastapi-instrumentator + Prometheus + Grafana
- **HTTP client:** httpx (async, con timeouts y reintentos)
- **Cliente sísmico:** USGS feed `summary/all_hour.geojson`
- **Tests:** pytest + httpx.AsyncClient + mongomock (o testcontainers para integración)
- **Empaquetado:** Docker + Docker Compose (archivos base + overlays)
- **Calidad de código:** ruff + black + pre-commit

---

## 4. Modelo de datos MongoDB

### 4.1 Colección `earthquakes`

Documento por evento sísmico (modelo interno transformado desde GeoJSON).

```json
{
  "_id": "ObjectId",
  "event_id": "us7000xxxx",
  "magnitude": 4.2,
  "location": "20 km NW of California",
  "region": "California",
  "latitude": 35.44,
  "longitude": -120.12,
  "depth": 10.5,
  "event_time": "2026-06-17T10:30:00Z",
  "geo": { "type": "Point", "coordinates": [-120.12, 35.44] },
  "ingested_at": "2026-06-17T10:33:01Z",
  "updated_at": "2026-06-17T10:31:00Z"
}
```

Índices:

- `event_id` **único** → dedup y upsert idempotente.
- `event_time` descendente → consultas por rango y ordenamiento por fecha (el más común).
- `magnitude` → filtros y ordenamiento por magnitud.
- Compuesto `(event_time desc, magnitude)` → patrón filtro temporal + orden/umbral de magnitud.
- `geo` **2dsphere** → consultas geoespaciales (extra justificable).

### 4.2 Colección `metrics`

Un documento por ventana horaria, actualizado de forma incremental.

```json
{
  "_id": "2026-06-17T10",
  "window": "2026-06-17T10",
  "window_start": "2026-06-17T10:00:00Z",
  "earthquake_count": 25,
  "sum_magnitude": 95.0,
  "avg_magnitude": 3.8,
  "max_magnitude": 6.1,
  "min_magnitude": 1.2,
  "buckets": { "micro": 3, "menor": 12, "ligero": 7, "moderado": 2, "fuerte": 1, "mayor": 0 }
}
```

Índices: `_id` es la ventana (acceso primario directo); índice en `window_start` para rangos.

> Nota: `avg_magnitude` se deriva en lectura como `sum_magnitude / earthquake_count`. Se puede materializar opcionalmente, pero la fuente de verdad son `sum` y `count` (atómicos).

### 4.3 Colección `hourly_reports`

Un documento por reporte horario (lo escribe Airflow).

```json
{
  "_id": "2026-06-17T10",
  "report_date": "2026-06-17T10:00:00Z",
  "window": "2026-06-17T10",
  "total_events": 120,
  "average_magnitude": 3.9,
  "max_magnitude": 6.8,
  "top_locations": ["California", "Alaska", "Chile"],
  "generated_at": "2026-06-17T11:00:05Z"
}
```

Índices: `_id`/`report_date` **único** → upsert idempotente del DAG; índice en `report_date` para rangos.

### 4.4 Rangos de magnitud (definidos por el candidato)

| Bucket | Rango |
|---|---|
| `micro` | `< 2.0` |
| `menor` | `2.0 – 3.9` |
| `ligero` | `4.0 – 4.9` |
| `moderado` | `5.0 – 5.9` |
| `fuerte` | `6.0 – 6.9` |
| `mayor` | `>= 7.0` |

### 4.5 Gotchas del feed USGS (documentarlos demuestra criterio)

1. **Orden de coordenadas GeoJSON = `[longitud, latitud, profundidad]`.** En el ejemplo `[-120.12, 35.44, 10.5]` → `longitude=-120.12`, `latitude=35.44`, `depth=10.5`. Invertirlo es el error clásico.
2. **`time` viene en epoch milisegundos** → convertir a `datetime` UTC: `datetime.fromtimestamp(props["time"]/1000, tz=timezone.utc)`.
3. **El feed `all_hour` reenvía la última hora completa en cada poll** → habrá solapamiento entre polls; la dedup por `event_id` es obligatoria.
4. **USGS revisa eventos** (cambia `mag`, `place`); el campo `updated` cambia. El upsert por `event_id` actualiza la revisión; solo los `upsertedId` nuevos se publican al bus para procesamiento.
5. **`mag` puede ser `null`** en eventos muy pequeños → modelar `magnitude` como opcional y excluir nulos del cálculo de métricas.
6. **`region` para `top_locations`:** heurística sobre `place` → tomar el texto después de `" of "` (p. ej. "20 km NW **of** California" → "California"); si no hay `" of "`, usar `place` completo.

---

## 5. Estructura del proyecto

Refinamiento de la estructura sugerida en la prueba, añadiendo capa de repositorios (SOLID), workers separados y overlays de Docker.

```
.
├── src/
│   ├── config/
│   │   ├── settings.py          # pydantic-settings (lee env)
│   │   ├── logging.py           # configuración structlog
│   │   └── constants.py         # rangos de magnitud, nombres de colección/stream
│   ├── models/
│   │   ├── earthquake.py        # modelo de dominio + DB (Pydantic)
│   │   ├── metric.py
│   │   └── report.py
│   ├── metadata/
│   │   ├── schemas.py           # schemas de API (request/response)
│   │   └── validators.py        # validadores de parámetros
│   ├── database/
│   │   ├── mongodb.py           # cliente Motor (singleton + lifespan)
│   │   └── indexes.py           # creación idempotente de índices
│   ├── repositories/
│   │   ├── base.py              # interfaz/Protocol del repositorio
│   │   ├── earthquake_repository.py
│   │   ├── metric_repository.py
│   │   └── report_repository.py
│   ├── clients/
│   │   └── usgs_client.py       # httpx async + reintentos + timeout
│   ├── events/
│   │   └── redis_bus.py         # publish/consume Redis Streams (L3)
│   ├── services/
│   │   ├── ingestion_service.py # poll 3 min, dedup, transform, emit
│   │   ├── processing_service.py# consume bus, métricas incrementales
│   │   ├── metrics_service.py    # lógica de métricas y buckets
│   │   └── reporting_service.py  # agregación de reportes
│   ├── api/
│   │   ├── main.py              # app FastAPI + lifespan + routers
│   │   ├── deps.py              # inyección de dependencias
│   │   ├── cache.py             # cache-aside Redis (L1)
│   │   └── routes/
│   │       ├── earthquakes.py
│   │       ├── metrics.py
│   │       ├── reports.py
│   │       ├── health.py
│   │       └── ws.py            # WebSocket /ws/earthquakes (L3)
│   ├── workers/
│   │   ├── ingestion_main.py    # entrypoint del servicio de ingesta
│   │   └── processing_main.py   # entrypoint del consumer de procesamiento
│   └── utils/
│       └── time.py              # ventanas horarias, parsing epoch
├── airflow/
│   └── dags/
│       └── hourly_report_dag.py
├── deploy/
│   ├── Dockerfile.app           # imagen común API + workers
│   └── Dockerfile.airflow       # extiende apache/airflow + deps
├── observability/               # L2
│   ├── prometheus.yml
│   └── grafana/
│       ├── dashboards/
│       └── provisioning/
├── tests/
│   ├── unit/
│   └── integration/
├── postman/
│   └── quipux_sismos.postman_collection.json
├── docs/
│   ├── architecture.md          # diagrama Mermaid + descripción
│   └── architecture.svg         # diagrama exportado (entregable)
├── .env.example
├── docker-compose.yml           # núcleo: mongo, redis, api, ingestion, processing, airflow
├── docker-compose.observability.yml  # overlay L2: prometheus, grafana
├── docker-compose.analytics.yml      # overlay L4: export/parquet (opcional)
├── requirements.txt
├── Makefile
├── README.md
└── PLAN.md                      # este documento
```

---

## 6. Especificación de componentes

### 6.1 Cliente USGS (`clients/usgs_client.py`)

- `httpx.AsyncClient` con timeout (p. ej. 10 s) y reintentos con backoff (3 intentos).
- Método `fetch_features() -> list[dict]` que devuelve `features`.
- Logging de cada llamada (status, nº de features, latencia).

### 6.2 Servicio de ingesta (`services/ingestion_service.py`)

Loop asíncrono cada `POLL_INTERVAL_SECONDS` (180). En cada ciclo:

1. Consultar USGS.
2. Mapear cada `feature` a modelo interno (cuidado con el orden de coordenadas y epoch ms).
3. `upsert` por `event_id` en `earthquakes`.
4. Si el evento es nuevo (`upsertedId` presente): publicarlo en el Redis Stream `earthquakes:new`.
5. Loguear: total recibidos, nuevos, actualizados, errores.

Transformación (núcleo):

```python
def to_domain(feature: dict) -> Earthquake:
    props = feature["properties"]
    lon, lat, depth = feature["geometry"]["coordinates"]  # [lon, lat, depth]
    event_time = datetime.fromtimestamp(props["time"] / 1000, tz=timezone.utc)
    return Earthquake(
        event_id=feature["id"],
        magnitude=props.get("mag"),
        location=props.get("place"),
        region=extract_region(props.get("place")),
        latitude=lat,
        longitude=lon,
        depth=depth,
        event_time=event_time,
        updated_at=datetime.fromtimestamp(props["updated"] / 1000, tz=timezone.utc),
    )
```

### 6.3 Procesamiento en tiempo real (`services/processing_service.py`)

Consumer del Redis Stream con consumer group. Por cada evento nuevo:

```python
async def process_event(eq: Earthquake) -> None:
    if eq.magnitude is None:
        return
    window = eq.event_time.strftime("%Y-%m-%dT%H")        # "2026-06-17T10"
    bucket = magnitude_bucket(eq.magnitude)
    await metrics_repo.upsert_increment(
        window=window,
        window_start=eq.event_time.replace(minute=0, second=0, microsecond=0),
        magnitude=eq.magnitude,
        bucket=bucket,
    )
    await bus.publish("earthquakes:live", eq)  # para WebSocket (L3)
```

Update atómico en el repositorio:

```python
await self.collection.update_one(
    {"_id": window},
    {
        "$setOnInsert": {"window": window, "window_start": window_start},
        "$inc": {"earthquake_count": 1, "sum_magnitude": magnitude, f"buckets.{bucket}": 1},
        "$max": {"max_magnitude": magnitude},
        "$min": {"min_magnitude": magnitude},
    },
    upsert=True,
)
```

> Estrategia de arranque: en la Fase 3 el procesamiento puede invocarse en línea (la ingesta llama directamente al servicio). En la Fase 8 se cambia el "emit" por una publicación al stream y el procesamiento pasa a ser un consumer independiente. La lógica de métricas no cambia: ese es el punto de tener la pieza desacoplada (SOLID/DIP).

### 6.4 API REST (FastAPI)

Endpoints mínimos (sección 4) + extras valorados:

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/earthquakes` | Lista paginada con filtros y ordenamiento |
| GET | `/earthquakes/{event_id}` | Detalle (extra) |
| GET | `/metrics` | Métricas por ventana (última o rango) |
| GET | `/reports` | Reportes horarios (último o rango) |
| GET | `/reports/{report_date}` | Reporte puntual (extra) |
| GET | `/health` | Liveness/readiness |
| WS | `/ws/earthquakes` | Stream de eventos en vivo (L3) |
| GET | `/internal/metrics` | Métricas Prometheus (L2) |

Parámetros de `/earthquakes` (validados con Pydantic):

- `min_magnitude`, `max_magnitude` (float)
- `start_time`, `end_time` (ISO 8601)
- `region` / `location` (substring, case-insensitive)
- `sort_by` ∈ {`event_time`, `magnitude`} (whitelist), `order` ∈ {`asc`, `desc`}
- `page` (>=1), `page_size` (default 50, máx 200)

Respuesta paginada genérica:

```json
{ "items": [], "total": 0, "page": 1, "page_size": 50, "pages": 0 }
```

Notas:

- Conexión Mongo gestionada con `lifespan` (abrir cliente Motor al iniciar, cerrarlo al apagar) → "gestión eficiente de conexiones".
- Paginación `limit/offset` con `total`; documentar *keyset pagination* como ruta de escalado.
- **Evitar el choque de nombres** entre el endpoint de negocio `/metrics` y el de Prometheus: exponer Prometheus en `/internal/metrics`.
- Manejo de errores consistente (404, 422 de Pydantic, 503 si Mongo no responde).

### 6.5 Airflow (`airflow/dags/hourly_report_dag.py`)

DAG horario (`@hourly`, `catchup=False`). Flujo: leer eventos de la ventana → agregar → calcular `top_locations` → upsert idempotente en `hourly_reports`.

```python
@dag(schedule="@hourly", start_date=datetime(2026, 1, 1),
     catchup=False, tags=["earthquakes"])
def hourly_report():
    @task
    def build_report():
        client = MongoClient(os.environ["MONGO_URI"])
        db = client[os.environ["MONGO_DB"]]
        window_start = (datetime.now(timezone.utc) - timedelta(hours=1)).replace(
            minute=0, second=0, microsecond=0)
        window_end = window_start + timedelta(hours=1)
        pipeline = [
            {"$match": {"event_time": {"$gte": window_start, "$lt": window_end},
                        "magnitude": {"$ne": None}}},
            {"$group": {
                "_id": None,
                "total_events": {"$sum": 1},
                "average_magnitude": {"$avg": "$magnitude"},
                "max_magnitude": {"$max": "$magnitude"},
                "regions": {"$push": "$region"},
            }},
        ]
        # ... derivar top_locations (3 más frecuentes), upsert por report_date
    build_report()

hourly_report()
```

Consideraciones: logging de eventos relevantes (sección 5); idempotencia por `report_date`; conexión Mongo por variable de entorno.

---

## 7. Docker

Requisito: `docker compose up` levanta la solución. El `docker-compose.yml` base incluye los servicios funcionales requeridos; los bonos van en overlays para mantener el arranque limpio.

`docker-compose.yml` (núcleo):

- `mongodb` (volumen persistente + healthcheck)
- `redis` (bus + caché)
- `api` (FastAPI/Uvicorn)
- `ingestion` (worker de ingesta)
- `processing` (worker consumer)
- `airflow-postgres` (metadatos)
- `airflow-init` (migración + usuario admin)
- `airflow-webserver` + `airflow-scheduler` (LocalExecutor)
- `mongo-express` (opcional, solo dev)

Overlays:

- `docker-compose.observability.yml` → `prometheus`, `grafana` (L2).
- `docker-compose.analytics.yml` → job/exportador Parquet (L4).

Comandos:

```bash
docker compose up                  # núcleo
docker compose -f docker-compose.yml -f docker-compose.observability.yml up   # + L2
```

Reglas (sección 7): toda config por variables de entorno; **sin credenciales hardcodeadas** (usar `.env` + `.env.example`); documentar el despliegue en el README.

`.env.example` (sin secretos reales):

```
MONGO_URI=mongodb://mongodb:27017
MONGO_DB=quipux_sismos
REDIS_URL=redis://redis:6379/0
USGS_FEED_URL=https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson
POLL_INTERVAL_SECONDS=180
LOG_LEVEL=INFO
API_HOST=0.0.0.0
API_PORT=8000
CACHE_TTL_SECONDS=45
EVENTS_STREAM=earthquakes:new
LIVE_STREAM=earthquakes:live
```

> Consideración de hardware: el stack completo con Airflow + observabilidad consume varios GB de RAM. Si la máquina es justa, los overlays permiten levantar primero el núcleo y añadir Grafana/Prometheus solo al demostrar el bono.

---

## 8. Plan de ejecución por fases

Cada fase: **Entregable · Criterio de aceptación · Prompt para Claude Code · Commit.**

### Fase 0 — Setup del repositorio

- **Entregable:** estructura de carpetas, `requirements.txt`, `.env.example`, `docker-compose.yml` mínimo (mongo + redis), `pyproject`/ruff/black, `pre-commit`, esqueleto de README.
- **Aceptación:** `docker compose up mongodb redis` levanta ambos; `ruff` y `black` pasan.
- **Prompt:** "Crea la estructura de carpetas de `PLAN.md` sección 5, el `requirements.txt` con el stack de la sección 3, `.env.example`, configuración de ruff/black/pre-commit y un `docker-compose.yml` con solo mongodb y redis con healthchecks y volúmenes."
- **Commit:** `chore: project scaffolding and base compose`

### Fase 1 — Núcleo de datos

- **Entregable:** `config/settings.py` (pydantic-settings), `config/logging.py` (structlog), `database/mongodb.py` (cliente Motor), `database/indexes.py`, modelos Pydantic (`earthquake`, `metric`, `report`), interfaces de repositorio.
- **Aceptación:** un script de arranque crea todos los índices de forma idempotente; los modelos validan ejemplos del feed.
- **Prompt:** "Implementa la capa de configuración (pydantic-settings + structlog), el cliente Motor como singleton con lifespan, los modelos Pydantic v2 de la sección 4 y la creación idempotente de índices de la sección 4. Define las interfaces de repositorio (Protocol)."
- **Commit:** `feat: data core (settings, logging, models, mongo, indexes)`

### Fase 2 — Cliente USGS + servicio de ingesta

- **Entregable:** `clients/usgs_client.py`, `services/ingestion_service.py`, `workers/ingestion_main.py`, `Dockerfile.app`, servicio `ingestion` en compose.
- **Aceptación:** el servicio corre, hace poll cada 3 min, inserta eventos sin duplicados (segundo poll no crea duplicados) y loguea nuevos/actualizados.
- **Prompt:** "Implementa el cliente USGS con httpx (timeout + reintentos), el `EarthquakeRepository` con upsert por `event_id`, y el servicio de ingesta con loop cada `POLL_INTERVAL_SECONDS` que transforma según la sección 6.2 (¡orden de coordenadas y epoch ms!), upserta y emite eventos nuevos (de momento vía llamada directa al procesamiento). Añade el Dockerfile y el servicio en compose."
- **Commit:** `feat: USGS client and ingestion service with dedup`

### Fase 3 — Procesamiento en tiempo real

- **Entregable:** `services/metrics_service.py`, `services/processing_service.py`, `MetricRepository` con update atómico, constantes de buckets.
- **Aceptación:** al ingerir eventos, la colección `metrics` refleja `count`, `sum`, `max`, `min` y `buckets` por ventana; el promedio derivado es correcto.
- **Prompt:** "Implementa el servicio de procesamiento y de métricas según la sección 6.3: clasificación por buckets (sección 4.4), update atómico `$inc`/`$max`/`$min` por ventana horaria, y promedio derivado en lectura. Conéctalo a la ingesta."
- **Commit:** `feat: real-time incremental metrics processing`

### Fase 4 — API REST con FastAPI

- **Entregable:** `api/main.py` (lifespan), routers de `earthquakes`, `metrics`, `reports`, `health`; schemas Pydantic de request/response; filtros, paginación y ordenamiento; servicio `api` en compose.
- **Aceptación:** los tres endpoints responden; filtros/paginación/ordenamiento funcionan; OpenAPI (`/docs`) documenta todo; `/health` verifica Mongo.
- **Prompt:** "Implementa la API de la sección 6.4: app FastAPI con lifespan (cliente Motor), routers por recurso, schemas Pydantic para query y respuesta, filtros (magnitud, tiempo, región), paginación `limit/offset` con `total`, ordenamiento por whitelist, `/health` y manejo de errores. Añade el servicio `api` en compose."
- **Commit:** `feat: FastAPI REST API with filters, pagination, sorting`

### Fase 5 — Airflow (reporte horario)

- **Entregable:** servicios de Airflow en compose (postgres + init + webserver + scheduler), `Dockerfile.airflow`, `hourly_report_dag.py`, `ReportRepository`.
- **Aceptación:** `docker compose up` levanta Airflow; el DAG aparece, se ejecuta manualmente y escribe en `hourly_reports`; reejecutar no duplica (idempotente).
- **Prompt:** "Configura Airflow 2.x con LocalExecutor y metadatos en Postgres dentro del compose (servicios postgres, init, webserver, scheduler) con `Dockerfile.airflow`. Implementa el DAG horario de la sección 6.5: agregación de la última ventana, `top_locations` por frecuencia de `region`, y upsert idempotente en `hourly_reports`."
- **Commit:** `feat: Airflow hourly report DAG`

### Fase 6 — Bono L1 (refinamiento)

- **Entregable:** revisión de Pydantic en todo, logging estructurado pulido (contexto por servicio), revisión Repository/SOLID, pool de conexiones confirmado, caché Redis cache-aside en `/metrics` y `/reports`.
- **Aceptación:** `/metrics` y `/reports` sirven desde caché en lecturas repetidas (verificable por logs/latencia); logs en JSON con contexto.
- **Prompt:** "Implementa cache-aside con Redis (`api/cache.py`) en `/metrics` y `/reports` con TTL configurable, y revisa que el logging structlog incluya contexto (`service`, `event_id`, `run_id`). Verifica que el cliente Motor reusa un único pool."
- **Commit:** `feat: redis caching and structured logging polish (L1)`

### Fase 7 — Bono L2 (observabilidad)

- **Entregable:** `prometheus-fastapi-instrumentator` en la API, métricas personalizadas (`events_ingested_total`, `events_processed_total`, `processing_latency_seconds`, `usgs_request_seconds`), overlay `docker-compose.observability.yml`, `prometheus.yml`, dashboards de Grafana provisionados.
- **Aceptación:** Prometheus scrapea `/internal/metrics`; Grafana muestra eventos ingeridos/hora, latencia de procesamiento y magnitud promedio.
- **Prompt:** "Añade observabilidad (sección 6.4 + overlay de la sección 7): instrumenta FastAPI con Prometheus en `/internal/metrics`, define métricas custom en ingesta y procesamiento, y crea el overlay con Prometheus + Grafana con dashboards provisionados."
- **Commit:** `feat: prometheus and grafana observability (L2)`

### Fase 8 — Bono L3 (event-driven + WebSocket)

- **Entregable:** `events/redis_bus.py` (Streams + consumer groups), la ingesta publica en `earthquakes:new`, `workers/processing_main.py` como consumer independiente, WebSocket `/ws/earthquakes` que reenvía `earthquakes:live`.
- **Aceptación:** ingesta y procesamiento corren como servicios separados comunicados solo por Redis; un cliente WebSocket recibe eventos nuevos en vivo; reiniciar el procesamiento no pierde eventos (consumer group).
- **Prompt:** "Refactoriza para usar Redis Streams (sección 6.3): la ingesta publica eventos nuevos en `earthquakes:new`; crea el worker de procesamiento como consumer independiente con consumer group; expón `/ws/earthquakes` que reenvía el stream `earthquakes:live`. Sin tocar la lógica de métricas."
- **Commit:** `feat: event-driven processing with redis streams and websocket (L3)`

### Fase 9 — Bono L4 (arquitectura analítica + Parquet)

- **Entregable:** `docs/architecture.md` con la propuesta analítica (capas transaccional vs analítica, almacenamiento histórico, datasets para ML, dashboards históricos y en vivo) **+** implementación ligera: tarea diaria en Airflow que exporta `earthquakes` a Parquet particionado por fecha en `data/parquet/`.
- **Aceptación:** existe el documento de diseño y el export genera archivos Parquet particionados consultables (p. ej. con DuckDB).
- **Prompt:** "Escribe la propuesta de arquitectura analítica de la sección 9 (medallion bronze/silver/gold, separación OLTP/OLAP, object storage para histórico, generación de datasets ML, dashboards) e implementa una tarea de Airflow que exporte `earthquakes` a Parquet particionado por día en `data/parquet/`."
- **Commit:** `feat: analytics architecture proposal and parquet export (L4)`

### Fase 10 — Calidad y entregables

- **Entregable:** tests (unit + integración), README completo (despliegue + decisiones + justificaciones de la sección 11), colección Postman, diagrama de arquitectura (Mermaid en `docs/` + SVG exportado), `Makefile`, smoke test final de `docker compose up`.
- **Aceptación:** `pytest` pasa; `docker compose up` arranca limpio desde cero; la colección Postman ejerce todos los endpoints; el README permite a un evaluador correr todo sin contexto previo.
- **Prompt:** "Crea tests con pytest (cliente USGS mockeado, transformación, update de métricas, API con httpx.AsyncClient y mongomock), un README completo (instrucciones de despliegue, arquitectura, decisiones y justificaciones de la sección 11), la colección Postman con todos los endpoints, el diagrama Mermaid en `docs/architecture.md` y un `Makefile` con atajos."
- **Commit:** `test/docs: tests, README, postman, architecture diagram`

---

## 9. Diagrama de arquitectura (Mermaid para el repo)

Pegar en `docs/architecture.md` (GitHub lo renderiza):

```mermaid
flowchart TD
    USGS["USGS API\n(feed all_hour)"]
    subgraph DC["Docker Compose"]
        ING["Servicio de ingesta\npoll 3 min · dedup"]
        BUS["Redis Streams\nbus de eventos"]
        PROC["Servicio de procesamiento\nmétricas en tiempo real"]
        MONGO[("MongoDB\nearthquakes · metrics · hourly_reports")]
        AIR["Airflow\nDAG horario"]
        API["FastAPI\nREST + WebSocket"]
    end
    CLI["Clientes / Postman"]

    USGS -->|GeoJSON| ING
    ING -->|upsert| MONGO
    ING -->|publica nuevos| BUS
    BUS -->|consume| PROC
    PROC -->|métricas| MONGO
    AIR <-->|lee / escribe| MONGO
    API -->|queries| MONGO
    API -.->|cache-aside| BUS
    API -->|REST + WS| CLI
```

---

## 10. Checklist de entregables (sección 10 de la prueba)

- [ ] Repositorio Git con historial limpio (commits por fase).
- [ ] README con instrucciones de ejecución, arquitectura y decisiones justificadas.
- [ ] Docker Compose funcional (`docker compose up` desde cero).
- [ ] Código fuente modular (estructura sección 5).
- [ ] Colección Postman con todos los endpoints.
- [ ] Diagrama de arquitectura (`docs/architecture.md` + SVG).
- [ ] (L1) Pydantic, logging estructurado, caché, conexiones eficientes.
- [ ] (L2) Prometheus + Grafana.
- [ ] (L3) Redis Streams + WebSocket.
- [ ] (L4) Propuesta analítica + export Parquet.

---

## 11. Texto base para el README (justificaciones)

> **Por qué MongoDB.** Los eventos sísmicos son documentos semiestructurados y de esquema variable (campos opcionales como `mag`); MongoDB absorbe escrituras de streaming con baja fricción y el `upsert` por `event_id` resuelve deduplicación y revisiones de eventos en una sola operación. Las métricas por ventana horaria mapean naturalmente a un documento actualizable atómicamente, y el aggregation framework cubre los reportes. Para volumen histórico, el sharding ofrece escalado horizontal.
>
> **Modelado e índices.** `earthquakes` indexa `event_id` (único, dedup), `event_time` (rangos/orden, el acceso más frecuente), `magnitude`, y un compuesto `(event_time, magnitude)` para el patrón filtro temporal + umbral de magnitud; `geo` 2dsphere habilita consultas geoespaciales. `metrics` usa la ventana como `_id` para acceso directo O(1). `hourly_reports` usa `report_date` único para que el DAG sea idempotente.
>
> **Métricas en tiempo real.** Se actualizan incrementalmente con operadores atómicos (`$inc`, `$max`, `$min`) guardando `sum_magnitude` y `earthquake_count`; el promedio se deriva en lectura para evitar drift de punto flotante y condiciones de carrera. Esto evita recalcular la colección completa por evento.
>
> **Diseño desacoplado (SOLID).** El patrón Repository con inyección de dependencias invierte la dependencia hacia interfaces (DIP). El bus de eventos (Redis Streams) desacopla ingesta de procesamiento: cada servicio tiene una única responsabilidad y se escala de forma independiente. Cambiar a Kafka sería sustituir un adaptador sin tocar la lógica de negocio.
>
> **Elección de Redis Streams sobre Kafka.** Para este volumen, Redis Streams ofrece procesamiento orientado a eventos con consumer groups, replay y backpressure, reutilizando el Redis de caché y reduciendo la complejidad operativa. Kafka queda como ruta de escalado para throughput muy alto y retención prolongada.

---

## 12. Cómo ejecutarlo con Claude Code

1. Inicializa el repo y coloca este `PLAN.md` en la raíz.
2. Trabaja **una fase por sesión**, en orden. Para cada fase usa el prompt sugerido, referenciando el plan: *"Implementa la Fase N siguiendo `PLAN.md`. Respeta el modelo de datos de la sección 4 y la estructura de la sección 5."*
3. Al terminar cada fase: corre `docker compose up` (o `pytest`), valida el criterio de aceptación y haz el commit indicado.
4. Pídele a Claude Code que actualice el README de forma incremental al final de cada fase, no todo al final.
5. Antes de entregar: smoke test completo desde cero (`docker compose down -v && docker compose up`), corre la colección Postman y revisa el checklist de la sección 10.

> Regla de oro: si una fase rompe el `docker compose up`, no avances a la siguiente hasta arreglarla. La solución debe estar siempre en estado ejecutable.
