# Zomato Data Platform

![dbt](https://img.shields.io/badge/dbt-Snowflake-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.x-017CEE?logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Apps-FF4B4B?logo=streamlit&logoColor=white)

Proyecto de **analytics engineering end-to-end** sobre datos de Zomato (restaurantes, usuarios, menú, pedidos, ítems y reseñas): ingesta y orquestación con **Apache Airflow**, modelado y pruebas de calidad con **dbt** sobre **Snowflake**, y una capa de **inteligencia artificial** que enriquece reseñas con LLM y expone dos aplicaciones en Streamlit (chat RAG sobre reseñas y text-to-SQL en lenguaje natural).

---

## Arquitectura

```text
                    ┌──────────────────────────────────────────────────────────┐
                    │                      Apache Airflow 3                    │
                    │        DAG: zomato_batch  (schedule: @daily)             │
                    └──────────────────────────────────────────────────────────┘
                                              │
          ┌───────────────────────────────────┼─────────────────────────────────┐
          ▼                                   ▼                                 ▼
  COPY INTO RAW (Snowflake)         dbt build --exclude tag:ai        python enrich_reviews.py
  desde stage @ZOMATO_RAW_STAGE     staging + marts core              (Gemini vía API OpenAI)
          │                                   │                                 │
          ▼                                   ▼                                 ▼
  ZOMATO.RAW                        ZOMATO.STAGING / MARTS            ZOMATO.AI.ENRICHED_REVIEWS
  restaurants, users, food,         dim_*, fct_*, mart_*                        │
  menu, orders, order_items,                                                  │
  reviews                                                                     ▼
          │                                              dbt build --select tag:ai
          │                                                       │
          │                                                       ▼
          │                                            mart_review_insights
          │
          ├────────────────► ai/rag_chat.py     (Streamlit · RAG sobre reseñas · embeddings Gemini)
          └────────────────► ai/text_to_sql.py  (Streamlit · pregunta en español → SQL → Snowflake)
```

**Flujo del DAG `zomato_batch`:**

1. `reload_raw` — `COPY INTO` de las tablas RAW desde el stage de Snowflake.
2. `dbt_build_core` — `dbt build --exclude tag:ai` (staging + dimensiones/factores/marts).
3. `enrich_reviews` — clasifica reseñas nuevas con un LLM (sentimiento, score, tópico, problema clave).
4. `dbt_build_ai` — `dbt build --select tag:ai` para construir `mart_review_insights`.

---

## Stack tecnológico

| Capa | Tecnología |
|---|---|
| Almacenamiento y cómputo | Snowflake (`ZOMATO` — esquemas `RAW`, `STAGING`, `MARTS`, `AI`) |
| Transformación y calidad | dbt Core + `dbt-snowflake` (modelos, tests, incrementalidad) |
| Orquestación | Apache Airflow 3 en Docker (LocalExecutor, Postgres, FAB auth) |
| Inteligencia artificial | Python + SDK `openai` apuntando a la API compatible de Gemini |
| Aplicaciones | Streamlit, pandas, NumPy, pyarrow (cache de embeddings en Parquet) |
| Secretos | Variables de entorno + archivos `.env` y `profiles.yml` fuera de Git |

---

## Estructura del repositorio

```text
.
├── models/
│   ├── staging/                 # Vistas stg_* + definiciones de fuentes y tests
│   │   ├── _sources.yml         # Fuentes RAW y AI
│   │   ├── _ai_sources.yml
│   │   ├── _staging.yml
│   │   └── stg_*.sql
│   └── marts/                   # Tablas finales: dimensiones, hechos y marts
│       ├── _marts.yml
│       ├── dim_*.sql
│       ├── fct_*.sql
│       └── mart_*.sql
├── macros/generate_schema_name.sql
├── analyses/ · seeds/ · snapshots/ · tests/
├── ai/
│   ├── enrich_reviews.py        # Enriquecimiento LLM de reseñas → ZOMATO.AI.ENRICHED_REVIEWS
│   ├── rag_chat.py              # App Streamlit: chat RAG sobre reseñas
│   ├── text_to_sql.py           # App Streamlit: preguntas en lenguaje natural → SQL
│   ├── review_embeddings_cache.parquet
│   └── .env.example
├── airflow/
│   ├── dags/zomato_batch.py     # DAG diario
│   ├── Dockerfile               # Imagen Airflow 3 + proveedores + venv de dbt
│   ├── docker-compose.yaml      # Postgres + api-server, scheduler, dag-processor
│   └── .env.example
├── dbt_project.yml
├── profiles.example.yml         # Plantilla de profiles.yml basada en env_var()
├── .gitignore
└── README.md
```

---

## Modelo de datos

### Staging (vistas)

| Modelo | Descripción |
|---|---|
| `stg_restaurants` | Restaurantes, ciudad, cocina, rating y costo para dos. |
| `stg_users` | Usuarios y atributos demográficos. |
| `stg_food` | Catálogo de platos (vegetariano / no vegetariano). |
| `stg_menu` | Relación plato–restaurante–precio. |
| `stg_orders` | Pedidos con estado, entregado, montos, impuestos y tiempos. |
| `stg_order_items` | Líneas de cada pedido. |
| `stg_reviews` | Reseñas (rating y comentario). |

### Marts (tablas)

| Modelo | Tipo | Descripción |
|---|---|---|
| `dim_customer` | Dimensión | Clientes con segmento de edad (`Gen Z`, `Millennials`, `Gen X`, `Boomer`). |
| `dim_date` | Dimensión | Calendario 2024–2026 con año, mes, día y fin de semana. |
| `dim_food` | Dimensión | Catálogo de platos. |
| `dim_restaurants` | Dimensión | Restaurantes limpios. |
| `fct_orders` | Hecho · incremental | Pedidos deduplicados por `order_id` (`merge`). |
| `fct_order_items` | Hecho · incremental | Ítems de pedido con contexto del pedido. |
| `mart_daily_city_revenueve` | Mart | Pedidos, tasa de cancelación, GMV y AOV por día y ciudad. |
| `mart_delivery_sla` | Mart | Tiempos de entrega por ciudad y hora (p50 y p90) de pedidos entregados. |
| `mart_restaurant_performance` | Mart | Pedidos, ingresos, rating promedio y tiempo de entrega por restaurante. |
| `mart_review_insights` | Mart · `tag: ai` | Reseñas enriquecidas por ciudad, tópico y sentimiento, con estrellas promedio y problemas detectados. |

**Calidad de datos:** tests declarados en YAML (`unique`, `not_null`, `accepted_values`, `relationships`) más los tests genéricos de dbt. `fct_orders` y `fct_order_items` usan `unique_key`, `incremental_strategy='merge'` y `on_schema_change='append_new_columns'`.

---

## Puesta en marcha

### 1. Requisitos

- Python 3.12+
- Docker Desktop (para Airflow)
- Cuenta de Snowflake con `ZOMATO_RAW_STAGE` y los esquemas `RAW`, `STAGING`, `MARTS`, `AI`
- dbt y dependencias de Python:

```bash
pip install dbt-snowflake snowflake-connector-python openai python-dotenv streamlit pandas numpy pyarrow
```

### 2. Variables de entorno para dbt

`profiles.yml` usa `env_var()`; **no contiene credenciales**. Copia la plantilla y define las variables:

```powershell
cd "ruta\al\proyecto"
Copy-Item profiles.example.yml profiles.yml

# Solo para la sesión actual (PowerShell)
$env:SNOWFLAKE_ACCOUNT  = "tu-cuenta-snowflake"
$env:SNOWFLAKE_USER     = "tu-usuario@dominio.com"
$env:SNOWFLAKE_PASSWORD = "tu-password-de-snowflake"
```

```bash
# Bash
export SNOWFLAKE_ACCOUNT="tu-cuenta-snowflake"
export SNOWFLAKE_USER="tu-usuario@dominio.com"
export SNOWFLAKE_PASSWORD="tu-password-de-snowflake"
```

Variables opcionales y sus valores por defecto: `SNOWFLAKE_WAREHOUSE` (`ZOMATO_WH`), `SNOWFLAKE_DATABASE` (`ZOMATO`), `SNOWFLAKE_ROLE` (`DBT_ROLE`), `SNOWFLAKE_SCHEMA` (`STAGING`).

> En Windows también puedes guardarlas de forma permanente para tu usuario con:
> `[Environment]::SetEnvironmentVariable("SNOWFLAKE_PASSWORD", "tu-password", "User")` (y repetir para `SNOWFLAKE_ACCOUNT` y `SNOWFLAKE_USER`). Abre una terminal nueva después.

### 3. Ejecutar dbt

```bash
dbt debug            # valida el perfil y la conexión
dbt build            # ejecuta modelos + tests (+ snapshots/seeds si existieran)
dbt run --exclude tag:ai
dbt run --select tag:ai
```

### 4. Aplicaciones de IA

```powershell
Copy-Item ai\.env.example ai\.env   # completa SNOWFLAKE_* y GEMINI_API_KEY
python ai\enrich_reviews.py         # enriquece reseñas nuevas con el LLM
streamlit run ai\rag_chat.py        # chat RAG sobre reseñas
streamlit run ai\text_to_sql.py     # preguntas en lenguaje natural -> SQL
```

Los scripts cargan `ai/.env` con `python-dotenv`. `ai/enrich_reviews.py` inserta resultados en `ZOMATO.AI.ENRICHED_REVIEWS`; `rag_chat.py` cachea los embeddings en `ai/review_embeddings_cache.parquet` y `text_to_sql.py` solo permite consultas `SELECT` sobre los marts.

### 5. Airflow en Docker

```powershell
cd airflow
Copy-Item .env.example .env   # completa credenciales + AIRFLOW_JWT_SECRET
docker compose up -d --build
```

- UI: [http://localhost:8080](http://localhost:8080) — usuario `admin` / contraseña `admin` (solo entorno local de desarrollo).
- Activa el DAG `zomato_batch`.
- `AIRFLOW_JWT_SECRET` es obligatorio: genera uno con `python -c "import secrets; print(secrets.token_urlsafe(48))"`.

---

## Seguridad

- **Nada sensible se versiona.** `.gitignore` excluye `profiles.yml`, `.user.yml`, `.env`, `.env.*` (salvo los `*.env.example`), `logs/`, `target/`, `dbt_packages/` y `__pycache__/`.
- `profiles.yml` obtiene cuenta, usuario y contraseña desde variables de entorno con `env_var('SNOWFLAKE_ACCOUNT')`, `env_var('SNOWFLAKE_USER')` y `env_var('SNOWFLAKE_PASSWORD')`.
- Los scripts de IA y Airflow leen sus credenciales desde `ai/.env` y `airflow/.env`, que están ignorados por Git.
- El secreto JWT de Airflow es obligatorio vía `AIRFLOW_JWT_SECRET` y no tiene valor por defecto en `docker-compose.yaml`.
- Las credenciales locales (`postgres/airflow` y `admin/admin`) son solo para el entorno de desarrollo local; no reutilices esas contraseñas en producción.
- Si sospechas que una credencial se filtró, **rótala de inmediato** y actualiza tus variables de entorno/`.env`.

---

## Autor

**Edwin Mejía** — [@EdwinMejiaMarin](https://github.com/EdwinMejiaMarin)
