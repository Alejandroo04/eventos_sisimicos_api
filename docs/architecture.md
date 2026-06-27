# Arquitectura

## 1. Vista general del sistema

El sistema consume el feed público de USGS, procesa eventos en (near) tiempo real,
los persiste en MongoDB, genera reportes horarios con Airflow y lo expone vía FastAPI.
Todo se ejecuta con Docker Compose.

```mermaid
flowchart TD
    USGS["USGS API\n(feed all_hour)"]
    subgraph DC["Docker Compose"]
        ING["Servicio de ingesta\npoll 3 min · dedup"]
        BUS["Redis Streams\nbus de eventos"]
        PROC["Servicio de procesamiento\nmétricas en tiempo real"]
        MONGO[("MongoDB\nearthquakes · metrics · hourly_reports")]
        AIR["Airflow\nDAG horario + export Parquet"]
        API["FastAPI\nREST + WebSocket"]
        OBS["Prometheus + Grafana"]
    end
    CLI["Clientes / Postman"]

    USGS -->|GeoJSON| ING
    ING -->|upsert| MONGO
    ING -->|publica nuevos| BUS
    BUS -->|consume| PROC
    PROC -->|métricas| MONGO
    PROC -->|publica live| BUS
    AIR <-->|lee / escribe| MONGO
    API -->|queries| MONGO
    API -.->|cache-aside| BUS
    API -->|REST + WS| CLI
    OBS -.->|scrape| API
    OBS -.->|scrape| ING
    OBS -.->|scrape| PROC
```

### Componentes

| Componente | Responsabilidad |
|---|---|
| `ingestion` | Poll a USGS, transformación GeoJSON→dominio, upsert con dedup, publica eventos nuevos. |
| `processing` | Consume el stream, calcula métricas incrementales por ventana horaria, publica live. |
| `api` | REST (earthquakes/metrics/reports/health) + WebSocket + métricas Prometheus. |
| `airflow` | Orquestación batch: reporte horario y export analítico a Parquet. |
| `mongodb` | Almacén transaccional (OLTP). |
| `redis` | Bus de eventos (Streams) + caché cache-aside. |
| `prometheus`/`grafana` | Observabilidad (overlay L2). |

La separación ingesta/procesamiento/API/orquestación sigue responsabilidad única (SRP)
y el patrón Repository con inyección de dependencias invierte la dependencia hacia
interfaces (DIP): cambiar el almacén o el bus es sustituir un adaptador.

---

## 2. Propuesta de arquitectura analítica (L4)

El almacén transaccional (MongoDB) está optimizado para escrituras de streaming y
lecturas operativas puntuales, no para analítica de gran volumen (escaneos históricos,
agregaciones masivas, *feature engineering* para ML). La propuesta separa los planos
**OLTP** y **OLAP**.

### 2.1 Separación OLTP / OLAP

- **OLTP (transaccional):** MongoDB. Ingesta en tiempo real, dedup por `event_id`,
  métricas por ventana, lecturas de la API. Retención corta/media (datos calientes).
- **OLAP (analítico):** *data lake* en almacenamiento de objetos (S3/GCS/Azure Blob)
  en formato columnar **Parquet**, consultado con motores como **DuckDB** (local/embebido),
  **Spark** o un *warehouse* (BigQuery/Snowflake). Retención larga (histórico completo).

La extracción del OLTP al lago se hace por lotes (Airflow) y/o por CDC en el futuro,
evitando que las cargas analíticas impacten la base operativa.

### 2.2 Arquitectura medallion (bronze / silver / gold)

```mermaid
flowchart LR
    MONGO[("MongoDB OLTP")] -->|export diario| BRONZE
    subgraph LAKE["Data Lake (object storage, Parquet)"]
        BRONZE["Bronze\ncrudo, particionado por fecha"]
        SILVER["Silver\nlimpio, tipado, dedup, enriquecido"]
        GOLD["Gold\nagregados/marts: por región, por día, buckets"]
    end
    BRONZE --> SILVER --> GOLD
    GOLD --> DASH["Dashboards históricos\n(Grafana/Metabase/Superset)"]
    SILVER --> ML["Datasets ML\n(feature store / Parquet)"]
```

- **Bronze:** copia cruda de `earthquakes` particionada por día (`event_date=YYYY-MM-DD`).
  Es lo que implementa el export de esta fase.
- **Silver:** datos limpios y tipados (sin nulos espurios, regiones normalizadas,
  deduplicados por `event_id`), listos para análisis.
- **Gold:** *data marts* de negocio: conteos y magnitudes por región/día, distribución
  por buckets, series temporales para reporting.

### 2.3 Datasets para ML

A partir de la capa Silver se generan datasets de *features* (Parquet/feature store):
sismicidad por región y ventana, *lags* temporales, profundidad, densidad espacial
(`geo` 2dsphere), para casos como predicción de réplicas o detección de anomalías.
La partición por fecha permite *training windows* reproducibles y *backfills*.

### 2.4 Dashboards: en vivo vs históricos

- **En vivo:** Grafana sobre Prometheus (eventos/hora, latencia de procesamiento,
  magnitud promedio) + WebSocket para el *feed* en tiempo real (ya implementados).
- **Históricos:** BI (Grafana/Metabase/Superset) sobre la capa Gold/Parquet vía DuckDB
  o el *warehouse*, para tendencias de largo plazo y análisis exploratorio.

### 2.5 Implementación ligera en esta fase

Un DAG diario de Airflow (`parquet_export`) exporta `earthquakes` a Parquet
**particionado por día** en `data/parquet/event_date=YYYY-MM-DD/`. Es idempotente por
partición (re-ejecutar un día reemplaza su partición) y los archivos son consultables
con DuckDB/pandas/pyarrow. Esta es la primera piedra (capa Bronze) de la arquitectura
medallion descrita arriba.

```sql
-- Ejemplo de consulta con DuckDB sobre el export:
SELECT event_date, count(*) AS eventos, avg(magnitude) AS mag_media
FROM read_parquet('data/parquet/**/*.parquet', hive_partitioning=true)
GROUP BY event_date
ORDER BY event_date;
```

### 2.6 Ruta de escalado

- Sustituir el almacenamiento local por *object storage* (S3/GCS) sin cambiar el formato.
- Migrar el bus a Kafka si el *throughput* y la retención lo exigen (el adaptador del bus
  queda aislado).
- *Sharding* de MongoDB para volumen histórico transaccional; *warehouse* gestionado para
  OLAP a gran escala.
