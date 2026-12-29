# Plataforma de Datos Zomato

**Español** | [English](README.md)

![dbt](https://img.shields.io/badge/dbt-Snowflake-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.x-017CEE?logo=apacheairflow&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Warehouse-29B5E8?logo=snowflake&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Apps-FF4B4B?logo=streamlit&logoColor=white)

![Arquitectura de la plataforma de datos Zomato](assets/architecture.svg)

Proyecto end-to-end de **analytics engineering** sobre un dataset demo de 10M de pedidos de delivery: **Apache Airflow 3** orquesta la ingesta y las transformaciones, **dbt** modela y testea el warehouse en **Snowflake**, y una **capa de IA** enriquece reseñas con un LLM y expone dos apps en **Streamlit** (un chat RAG sobre reseñas y un asistente de text-to-SQL en lenguaje natural).

---

## Problema de negocio y KPIs

Un marketplace de delivery necesita una vista confiable de demanda, operaciones y voz del cliente en lugar de extracciones ad-hoc. Esta plataforma entrega KPIs actualizados diariamente para:

| KPI | Pregunta de negocio |
|---|---|
| Tasa de pedidos entregados / tasa de cancelación | ¿Cuánta demanda se pierde antes de la entrega? |
| GMV entregado y AOV | ¿Dónde se generan los ingresos? |
| Tiempo de entrega p50 / p90 por ciudad y hora | ¿Dónde están los outliers de SLA? |
| Desempeño de restaurantes | ¿Qué socios impulsan volumen y satisfacción? |
| Tema y sentimiento de reseñas | ¿De qué se quejan los clientes? |

> **Nota de datos:** el warehouse contiene un **dataset demo de 10M de pedidos** (2024-01-01 → 2026-06-30) usado para probar el pipeline a escala. Los patrones uniformes entre ciudades son una propiedad de este dataset generado y no deben leerse como desempeño real de Zomato.

---

## Panorama del warehouse (KPIs verificados)

| Métrica | Valor |
|---|---:|
| Pedidos | **10,000,000** |
| Pedidos entregados | **9,150,122 (91.50%)** |
| Cancelados / reembolsados | 599,251 (**5.99%**) / 250,627 (**2.51%**) |
| GMV entregado | **4.42B** (moneda del dataset) |
| Valor promedio de pedido | **482.85** |
| Ciudades / restaurantes | **552 / 148,541** |
| Tiempo promedio de entrega | **31.1 min** (mediana 31.0) |
| Calificación promedio del cliente | **4.15 / 5** |
| Reseñas disponibles / piloto enriquecido con LLM | 300,000 / **30** |

**Principales mercados:** Bangalore — 1.11M pedidos, 536.7M GMV; Delhi — 851K pedidos, 407.1M GMV; Chennai — 779K pedidos, 355.6M GMV; Hyderabad — 731K, 335.7M; Pune — 734K, 335.1M. Las tasas de cancelación están en **8.4–8.6%** en las ciudades más grandes y llegan a **10.2%** en mercados más pequeños como Dewas (2,539 pedidos) y Jagtial (1,941).

**Principales combinaciones de cocina por GMV:** North Indian + Chinese (465K pedidos, 223.1M), Indian + Chinese (292K, 138.9M), Indian (342K, 134.1M), North Indian (300K, 122.9M), Chinese (263K, 110.7M), Pizzas (193K, 101.7M).

**SLA de entrega:** `mart_delivery_sla` calcula los minutos de entrega p50/p90 por ciudad y hora del pedido. Ejemplos: Madurai a las 20:00 — p50 31.0 min, p90 45.0 min en 4,302 pedidos.

### Recomendaciones

1. **Foco operativo:** empezar por ciudades pequeñas con alta cancelación (10%+ vs 8.5% promedio) y por ciudades de alto volumen donde un cambio de 0.1 puntos en cancelación mueve miles de pedidos; combinar tasa de cancelación con GMV para priorizar mercados.
2. **Monitoreo de SLA:** alertar sobre p90 (no solo el promedio) por ciudad/hora — el promedio es plano en ~31 minutos, así que p90 expone la cola que genera malas reseñas.
3. **Mezcla de producto:** proteger las combinaciones de alto GMV North Indian + Chinese y estilo Biryani/Pizza en las principales ciudades; usar el GMV por cocina para guiar la adquisición de restaurantes.
4. **Escalar la capa de IA antes de actuar sobre ella:** el pipeline de enriquecimiento funciona end-to-end sobre **30 reseñas (5 temas, 3 etiquetas de sentimiento)**; clasificar el corpus completo de 300K reseñas antes de usar `mart_review_insights` para decisiones de causa raíz.
5. **Llevar a producción:** agregar freshness y tests de fuentes dbt a CI, programar el DAG en un entorno gestionado de Airflow/Snowflake y desplegar las apps de Streamlit detrás de SSO.

---

## Arquitectura y orquestación

```text
@ZOMATO_RAW_STAGE (restaurants, users, food, menu, orders, order_items, reviews)
        │  COPY INTO
        ▼
ZOMATO.RAW ──► dbt staging ──► dbt marts (dim_*, fct_*, mart_*)
        │                              ▲
        │  enrich_reviews.py           │ dbt build --select tag:ai
        ▼                              │
ZOMATO.AI.ENRICHED_REVIEWS ──► mart_review_insights
        │
        ├── ai/rag_chat.py      (Streamlit · RAG sobre reseñas · embeddings Gemini)
        └── ai/text_to_sql.py   (Streamlit · pregunta en español → SQL → Snowflake)
```

**DAG `zomato_batch` (schedule `@daily`):**

1. `reload_raw` — `COPY INTO` las tablas RAW desde el stage de Snowflake.
2. `dbt_build_core` — `dbt build --exclude tag:ai` (staging + dimensiones/hechos/marts).
3. `enrich_reviews` — clasifica reseñas nuevas con un LLM (sentimiento, puntaje, tema, problema clave).
4. `dbt_build_ai` — `dbt build --select tag:ai` para construir `mart_review_insights`.

---

## Stack

| Capa | Tecnología |
|---|---|
| Almacenamiento y cómputo | Snowflake (`ZOMATO`: `RAW`, `STAGING`, `MARTS`, `AI`) |
| Transformación y calidad | dbt Core + `dbt-snowflake` (modelos, tests, modelos incrementales) |
| Orquestación | Apache Airflow 3 en Docker (LocalExecutor, Postgres, FAB auth) |
| IA | Python + OpenAI SDK apuntando a la API compatible de Gemini |
| Apps | Streamlit, pandas, NumPy, pyarrow (caché Parquet de embeddings) |
| Secretos | Variables de entorno + `.env` y `profiles.yml` fuera de Git |

---

## Modelo de datos

### Staging (vistas)

| Modelo | Descripción |
|---|---|
| `stg_restaurants` | Restaurantes, ciudad, cocina, calificación, costo para dos |
| `stg_users` | Usuarios y atributos demográficos |
| `stg_food` | Catálogo de platos (vegetariano / no vegetariano) |
| `stg_menu` | Relación plato–restaurante–precio |
| `stg_orders` | Pedidos con estado, flag de entrega, montos, impuestos, tiempos |
| `stg_order_items` | Líneas de pedido |
| `stg_reviews` | Reseñas (calificación y texto) |

### Marts (tablas)

| Modelo | Tipo | Descripción |
|---|---|---|
| `dim_customer` | Dimensión | Clientes con segmento de edad (Gen Z, Millennials, Gen X, Boomer) |
| `dim_date` | Dimensión | Calendario 2024–2026 con año, mes, día y flag de fin de semana |
| `dim_food` | Dimensión | Catálogo de platos |
| `dim_restaurants` | Dimensión | Restaurantes limpios |
| `fct_orders` | Hecho · incremental | Pedidos deduplicados por `order_id` (`merge`) |
| `fct_order_items` | Hecho · incremental | Líneas de pedido enriquecidas con contexto del pedido |
| `mart_daily_city_revenueve` | Mart | Pedidos, tasa de cancelación, GMV y AOV por día y ciudad |
| `mart_delivery_sla` | Mart | Tiempo de entrega p50 y p90 por ciudad y hora (pedidos entregados) |
| `mart_restaurant_performance` | Mart | Pedidos, ingresos, calificación promedio y tiempo de entrega por restaurante |
| `mart_review_insights` | Mart · `tag: ai` | Reseñas enriquecidas por LLM por ciudad, tema, sentimiento, estrellas y problemas señalados |

**Calidad de datos:** tests YAML (`unique`, `not_null`, `accepted_values`, `relationships`) más tests genéricos de dbt. `fct_orders` y `fct_order_items` usan `unique_key`, `incremental_strategy='merge'` y `on_schema_change='append_new_columns'`.

---

## Estructura del repositorio

```text
.
├── models/
│   ├── staging/                 # vistas stg_*, fuentes y tests
│   │   ├── _sources.yml
│   │   ├── _ai_sources.yml
│   │   ├── _staging.yml
│   │   └── stg_*.sql
│   └── marts/                   # dims, facts y marts
│       ├── _marts.yml
│       ├── dim_*.sql
│       ├── fct_*.sql
│       └── mart_*.sql
├── macros/generate_schema_name.sql
├── analyses/ · seeds/ · snapshots/ · tests/
├── ai/
│   ├── enrich_reviews.py        # Enriquecimiento LLM de reseñas → ZOMATO.AI.ENRICHED_REVIEWS
│   ├── rag_chat.py              # Chat RAG de Streamlit sobre reseñas
│   ├── text_to_sql.py           # Streamlit lenguaje natural → SQL
│   ├── review_embeddings_cache.parquet
│   └── .env.example
├── airflow/
│   ├── dags/zomato_batch.py     # DAG diario
│   ├── Dockerfile               # Airflow 3 + providers + venv de dbt
│   ├── docker-compose.yaml      # Postgres + api-server, scheduler, dag-processor
│   └── .env.example
├── assets/architecture.svg
├── dbt_project.yml
├── profiles.example.yml         # Plantilla de profiles.yml basada en env_var()
├── .gitignore
└── README.md
```

---

## Setup

**Requisitos:** Python 3.12+, Docker Desktop (para Airflow) y una cuenta de Snowflake con `ZOMATO_RAW_STAGE` y los schemas `RAW`, `STAGING`, `MARTS`, `AI`.

```bash
pip install dbt-snowflake snowflake-connector-python openai python-dotenv streamlit pandas numpy pyarrow
```

### 1. Variables de entorno para dbt

`profiles.yml` usa `env_var()` y no contiene credenciales. Copiar la plantilla y definir las variables:

```powershell
cd "path\to\project"
Copy-Item profiles.example.yml profiles.yml
$env:SNOWFLAKE_ACCOUNT  = "your-snowflake-account"
$env:SNOWFLAKE_USER     = "you@domain.com"
$env:SNOWFLAKE_PASSWORD = "your-snowflake-password"
```

```bash
# Bash
export SNOWFLAKE_ACCOUNT="your-snowflake-account"
export SNOWFLAKE_USER="you@domain.com"
export SNOWFLAKE_PASSWORD="your-snowflake-password"
```

Variables opcionales y valores por defecto: `SNOWFLAKE_WAREHOUSE` (`ZOMATO_WH`), `SNOWFLAKE_DATABASE` (`ZOMATO`), `SNOWFLAKE_ROLE` (`DBT_ROLE`), `SNOWFLAKE_SCHEMA` (`STAGING`).

### 2. Ejecutar dbt

```bash
dbt debug            # validar perfil y conexión
dbt build            # modelos + tests (+ snapshots/seeds si existen)
dbt run --exclude tag:ai
dbt run --select tag:ai
```

### 3. Apps de IA

```powershell
Copy-Item ai\.env.example ai\.env   # completar SNOWFLAKE_* y GEMINI_API_KEY
python ai\enrich_reviews.py         # enriquecer reseñas nuevas con el LLM
streamlit run ai\rag_chat.py        # chat RAG sobre reseñas
streamlit run ai\text_to_sql.py     # lenguaje natural → SQL
```

Los scripts cargan `ai/.env` vía `python-dotenv`. `enrich_reviews.py` inserta en `ZOMATO.AI.ENRICHED_REVIEWS`; `rag_chat.py` cachea embeddings en `ai/review_embeddings_cache.parquet`; `text_to_sql.py` solo permite sentencias `SELECT` sobre los marts.

### 4. Airflow en Docker

```powershell
cd airflow
Copy-Item .env.example .env   # completar credenciales + AIRFLOW_JWT_SECRET
docker compose up -d --build
```

- UI: [http://localhost:8080](http://localhost:8080) — `admin` / `admin` (solo desarrollo local).
- Activar el DAG `zomato_batch`.
- `AIRFLOW_JWT_SECRET` es obligatorio: generar uno con `python -c "import secrets; print(secrets.token_urlsafe(48))"`.

---

## Seguridad

- **Nada sensible está versionado.** `.gitignore` excluye `profiles.yml`, `.user.yml`, `.env`, `.env.*` (excepto `*.env.example`), `logs/`, `target/`, `dbt_packages/` y `__pycache__/`.
- `profiles.yml` lee cuenta, usuario y contraseña desde variables de entorno.
- Los scripts de IA y Airflow leen credenciales desde `ai/.env` y `airflow/.env`, ambos ignorados por Git.
- `AIRFLOW_JWT_SECRET` es obligatorio y no tiene valor por defecto en `docker-compose.yaml`.
- Las credenciales locales (`postgres/airflow`, `admin/admin`) son solo para desarrollo local.

---

## Limitaciones y siguientes pasos

- **Datos a escala demo:** 10M pedidos prueban el pipeline, pero los patrones uniformes de ciudad/cancelación/entrega limitan la interpretación real; reemplazar por un feed de producción con geografía, costos y socios de entrega reales.
- **Solo piloto de IA:** 30 de 300,000 reseñas están enriquecidas; el costo del LLM, los rate limits y la evaluación necesitan planificación antes del enriquecimiento completo.
- **Sin CI/CD ni scheduler de producción todavía:** los tests dbt corren vía Airflow local; agregar GitHub Actions CI, dbt source freshness, alertas de Slack/PagerDuty y monitoreo de costos de Snowflake.
- **Sin datos de costos ni promociones:** unit economics y ROI de promociones quedan fuera de alcance hasta modelar datos financieros.
- **Siguiente:** desplegar apps de Streamlit (SSO), agregar CI, escalar el enriquecimiento por lotes, agregar una capa semántica/definiciones de métricas para BI.

## Autor

**Edwin Mejía** — [@EdwinMejiaMarin](https://github.com/EdwinMejiaMarin) · [LinkedIn](https://www.linkedin.com/in/edwin-andres-mejia-marin-6a3646368/)
