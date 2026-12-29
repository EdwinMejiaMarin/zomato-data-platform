# Zomato Data Platform

**English** | [Español](README.es.md)

![dbt](https://img.shields.io/badge/dbt-Snowflake-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.x-017CEE?logo=apacheairflow&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Warehouse-29B5E8?logo=snowflake&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Apps-FF4B4B?logo=streamlit&logoColor=white)

![Zomato data platform architecture](assets/architecture.svg)

End-to-end **analytics engineering** project on a 10M-order food-delivery demo dataset: **Apache Airflow 3** orchestrates ingestion and transformations, **dbt** models and tests the warehouse in **Snowflake**, and an **AI layer** enriches reviews with an LLM and exposes two **Streamlit** apps (a RAG chat over reviews and a natural-language text-to-SQL assistant).

---

## Business problem & KPIs

A delivery marketplace needs one trustworthy view of demand, operations and customer voice instead of ad-hoc extracts. This platform delivers daily-refreshed KPIs for:

| KPI | Business question |
|---|---|
| Delivered order rate / cancellation rate | How much demand is lost before delivery? |
| Delivered GMV and AOV | Where is revenue being generated? |
| Delivery time p50 / p90 by city and hour | Where are the SLA outliers? |
| Restaurant performance | Which partners drive volume and satisfaction? |
| Review topic and sentiment | What are customers complaining about? |

> **Data note:** the warehouse contains a **10M-order demo dataset** (2024-01-01 → 2026-06-30) used to prove the pipeline at scale. The uniform patterns across cities are a property of this generated dataset and should not be read as real Zomato performance.

---

## Snapshot of the warehouse (verified KPIs)

| Metric | Value |
|---|---:|
| Orders | **10,000,000** |
| Delivered orders | **9,150,122 (91.50%)** |
| Cancelled / refunded | 599,251 (**5.99%**) / 250,627 (**2.51%**) |
| Delivered GMV | **4.42B** (dataset currency) |
| Average order value | **482.85** |
| Cities / restaurants | **552 / 148,541** |
| Average delivery time | **31.1 min** (median 31.0) |
| Average customer rating | **4.15 / 5** |
| Review rows available / LLM-enriched pilot | 300,000 / **30** |

**Top markets:** Bangalore — 1.11M orders, 536.7M GMV; Delhi — 851K orders, 407.1M GMV; Chennai — 779K orders, 355.6M GMV; Hyderabad — 731K, 335.7M; Pune — 734K, 335.1M. Cancellation rates sit at **8.4–8.6%** in the largest cities and reach **10.2%** in smaller markets such as Dewas (2,539 orders) and Jagtial (1,941).

**Top cuisine combinations by GMV:** North Indian + Chinese (465K orders, 223.1M), Indian + Chinese (292K, 138.9M), Indian (342K, 134.1M), North Indian (300K, 122.9M), Chinese (263K, 110.7M), Pizzas (193K, 101.7M).

**Delivery SLA:** `mart_delivery_sla` computes p50/p90 delivery minutes by city and order hour. Examples: Madurai at 20:00 — p50 31.0 min, p90 45.0 min across 4,302 orders.

### Recommendations

1. **Operational focus:** start with cancellation-heavy smaller cities (10%+ vs 8.5% average) and with high-volume cities where a 0.1-point cancellation change moves thousands of orders; combine cancellation rate with GMV to rank markets.
2. **SLA monitoring:** alert on p90 (not only the average) by city/hour — the average is flat at ~31 minutes, so p90 exposes the tail that drives bad reviews.
3. **Product mix:** protect the North Indian + Chinese and Biryani/Pizza-style high-GMV combos in top cities; use cuisine-level GMV to guide restaurant acquisition.
4. **Scale the AI layer before acting on it:** the enrichment pipeline works end-to-end on **30 reviews (5 topics, 3 sentiment labels)**; classify the full 300K review corpus before using `mart_review_insights` for root-cause decisions.
5. **Productionise:** add dbt source freshness and tests to CI, schedule the DAG in a managed Airflow/Snowflake environment, and deploy the Streamlit apps behind SSO.

---

## Architecture & orchestration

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
        ├── ai/rag_chat.py      (Streamlit · RAG over reviews · Gemini embeddings)
        └── ai/text_to_sql.py   (Streamlit · Spanish question → SQL → Snowflake)
```

**DAG `zomato_batch` (schedule `@daily`):**

1. `reload_raw` — `COPY INTO` the RAW tables from the Snowflake stage.
2. `dbt_build_core` — `dbt build --exclude tag:ai` (staging + dimensions/facts/marts).
3. `enrich_reviews` — classifies new reviews with an LLM (sentiment, score, topic, key issue).
4. `dbt_build_ai` — `dbt build --select tag:ai` to build `mart_review_insights`.

---

## Stack

| Layer | Technology |
|---|---|
| Storage & compute | Snowflake (`ZOMATO`: `RAW`, `STAGING`, `MARTS`, `AI`) |
| Transformation & quality | dbt Core + `dbt-snowflake` (models, tests, incremental models) |
| Orchestration | Apache Airflow 3 in Docker (LocalExecutor, Postgres, FAB auth) |
| AI | Python + OpenAI SDK pointed at the Gemini-compatible API |
| Apps | Streamlit, pandas, NumPy, pyarrow (Parquet embedding cache) |
| Secrets | Environment variables + `.env` and `profiles.yml` kept out of Git |

---

## Data model

### Staging (views)

| Model | Description |
|---|---|
| `stg_restaurants` | Restaurants, city, cuisine, rating, cost for two |
| `stg_users` | Users and demographic attributes |
| `stg_food` | Dish catalogue (vegetarian / non-vegetarian) |
| `stg_menu` | Dish–restaurant–price relationship |
| `stg_orders` | Orders with status, delivered flag, amounts, taxes, times |
| `stg_order_items` | Order line items |
| `stg_reviews` | Reviews (rating and text) |

### Marts (tables)

| Model | Type | Description |
|---|---|---|
| `dim_customer` | Dimension | Customers with age segment (Gen Z, Millennials, Gen X, Boomer) |
| `dim_date` | Dimension | Calendar 2024–2026 with year, month, day and weekend flag |
| `dim_food` | Dimension | Dish catalogue |
| `dim_restaurants` | Dimension | Cleaned restaurants |
| `fct_orders` | Fact · incremental | Orders deduplicated by `order_id` (`merge`) |
| `fct_order_items` | Fact · incremental | Order items enriched with order context |
| `mart_daily_city_revenueve` | Mart | Orders, cancellation rate, GMV and AOV by day and city |
| `mart_delivery_sla` | Mart | Delivery time p50 and p90 by city and hour (delivered orders) |
| `mart_restaurant_performance` | Mart | Orders, revenue, average rating and delivery time per restaurant |
| `mart_review_insights` | Mart · `tag: ai` | LLM-enriched reviews by city, topic, sentiment, stars and flagged issues |

**Data quality:** YAML tests (`unique`, `not_null`, `accepted_values`, `relationships`) plus generic dbt tests. `fct_orders` and `fct_order_items` use `unique_key`, `incremental_strategy='merge'` and `on_schema_change='append_new_columns'`.

---

## Repository structure

```text
.
├── models/
│   ├── staging/                 # stg_* views, sources and tests
│   │   ├── _sources.yml
│   │   ├── _ai_sources.yml
│   │   ├── _staging.yml
│   │   └── stg_*.sql
│   └── marts/                   # Dims, facts and marts
│       ├── _marts.yml
│       ├── dim_*.sql
│       ├── fct_*.sql
│       └── mart_*.sql
├── macros/generate_schema_name.sql
├── analyses/ · seeds/ · snapshots/ · tests/
├── ai/
│   ├── enrich_reviews.py        # LLM review enrichment → ZOMATO.AI.ENRICHED_REVIEWS
│   ├── rag_chat.py              # Streamlit RAG chat over reviews
│   ├── text_to_sql.py           # Streamlit natural language → SQL
│   ├── review_embeddings_cache.parquet
│   └── .env.example
├── airflow/
│   ├── dags/zomato_batch.py     # Daily DAG
│   ├── Dockerfile               # Airflow 3 + providers + dbt venv
│   ├── docker-compose.yaml      # Postgres + api-server, scheduler, dag-processor
│   └── .env.example
├── assets/architecture.svg
├── dbt_project.yml
├── profiles.example.yml         # env_var()-based profiles.yml template
├── .gitignore
└── README.md
```

---

## Setup

**Requirements:** Python 3.12+, Docker Desktop (for Airflow), and a Snowflake account with `ZOMATO_RAW_STAGE` and schemas `RAW`, `STAGING`, `MARTS`, `AI`.

```bash
pip install dbt-snowflake snowflake-connector-python openai python-dotenv streamlit pandas numpy pyarrow
```

### 1. dbt environment variables

`profiles.yml` uses `env_var()` and contains no credentials. Copy the template and define the variables:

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

Optional variables and defaults: `SNOWFLAKE_WAREHOUSE` (`ZOMATO_WH`), `SNOWFLAKE_DATABASE` (`ZOMATO`), `SNOWFLAKE_ROLE` (`DBT_ROLE`), `SNOWFLAKE_SCHEMA` (`STAGING`).

### 2. Run dbt

```bash
dbt debug            # validate profile and connection
dbt build            # models + tests (+ snapshots/seeds if present)
dbt run --exclude tag:ai
dbt run --select tag:ai
```

### 3. AI apps

```powershell
Copy-Item ai\.env.example ai\.env   # fill SNOWFLAKE_* and GEMINI_API_KEY
python ai\enrich_reviews.py         # enrich new reviews with the LLM
streamlit run ai\rag_chat.py        # RAG chat over reviews
streamlit run ai\text_to_sql.py     # natural language → SQL
```

Scripts load `ai/.env` via `python-dotenv`. `enrich_reviews.py` inserts into `ZOMATO.AI.ENRICHED_REVIEWS`; `rag_chat.py` caches embeddings in `ai/review_embeddings_cache.parquet`; `text_to_sql.py` only allows `SELECT` statements over the marts.

### 4. Airflow in Docker

```powershell
cd airflow
Copy-Item .env.example .env   # fill credentials + AIRFLOW_JWT_SECRET
docker compose up -d --build
```

- UI: [http://localhost:8080](http://localhost:8080) — `admin` / `admin` (local development only).
- Enable the `zomato_batch` DAG.
- `AIRFLOW_JWT_SECRET` is mandatory: generate one with `python -c "import secrets; print(secrets.token_urlsafe(48))"`.

---

## Security

- **Nothing sensitive is versioned.** `.gitignore` excludes `profiles.yml`, `.user.yml`, `.env`, `.env.*` (except `*.env.example`), `logs/`, `target/`, `dbt_packages/` and `__pycache__/`.
- `profiles.yml` reads account, user and password from environment variables.
- AI and Airflow scripts read credentials from `ai/.env` and `airflow/.env`, both ignored by Git.
- `AIRFLOW_JWT_SECRET` is required with no default in `docker-compose.yaml`.
- Local credentials (`postgres/airflow`, `admin/admin`) are for local development only.

---

## Limitations & next steps

- **Demo-scale data:** 10M orders prove the pipeline, but the uniform city/cancellation/delivery patterns limit real-world interpretation; swap in a production feed with real geography, costs and delivery partners.
- **AI pilot only:** 30 of 300,000 reviews are enriched; LLM cost, rate limits and evaluation need planning before full-corpus enrichment.
- **No CI/CD or production scheduler yet:** dbt tests run through Airflow locally; add GitHub Actions CI, dbt source freshness, Slack/PagerDuty alerts and Snowflake cost monitoring.
- **No cost or promotion data:** unit economics and promotion ROI are out of scope until finance data is modelled.
- **Next:** deploy Streamlit apps (SSO), add CI, scale enrichment in batches, add a semantic layer/metrics definitions for BI.

## Author

**Edwin Mejía** — [@EdwinMejiaMarin](https://github.com/EdwinMejiaMarin) · [LinkedIn](https://www.linkedin.com/in/edwin-andres-mejia-marin-6a3646368/)
