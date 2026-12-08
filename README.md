# Gridcast — Electricity Demand Forecasting (PJM)

End-to-end ML portfolio project. Predicts short-term zonal electricity load on the
PJM Interconnection using EIA-930 hourly demand data, PJM real-time LMP data, and
weather data.

**Stack:** EIA-930 + PJM Data Miner 2 + Open-Meteo → Kafka → TimescaleDB → dbt →
LightGBM → FastAPI → Shiny, self-hosted on a Mac Mini via Docker Compose and
Cloudflare Tunnel.

### Access the live dashboard [here](https://dashboard.gridcast.info)

## Architecture

![architecture](/references/images/gridcast_system_architecture.svg)

See [`references/architecture.md`](references/architecture.md) for the full
architecture, data sources, ML details, and build sequence. See `CLAUDE.md` for repo
conventions.

---

## Documentation

Deeper reference docs live in [`references/`](references/):

| Doc | What's in it |
|---|---|
| [`architecture.md`](references/architecture.md) | Full stack, data sources, ML details |
| [`data-flow.md`](references/data-flow.md) | Diagrams tracing every byte from source API to serving (see snapshot below) |
| [`data-dictionary.md`](references/data-dictionary.md) | Power-industry glossary + raw column reference for every source |
| [`schema.md`](references/schema.md) | TimescaleDB table definitions |
| [`best-practices.md`](references/best-practices.md) | Per-tool quality checklist and repo conventions |

<!--**Ingestion data flow** (from `data-flow.md` — sources → Kafka → TimescaleDB, everything below is running today):-->
<!-- ![data flow: sources through storage](references/images/data_flow_ingestion.png)-->


---

## Project Organization

```
├── gridcast/            <- Load-forecasting package (pip install -e .)
│   ├── config.py        <- Path constants, DB connection, logging setup
│   ├── dataset.py       <- Data loading (TimescaleDB, historical CSVs)
│   ├── features.py      <- Python-side features (cyclical encoding, holidays)
│   ├── modeling/        <- train.py (LightGBM -> MLflow), predict.py (registry -> predict)
│   └── monitoring/      <- Drift checks and prediction logging
├── lmp_model/           <- LMP pricing model package (pnode GNN)
├── network_reference/   <- Re-runnable builders for the GNN topology
├── maintenance/         <- Re-runnable gap fillers to run after an ingestion outage
├── _archive/scripts/    <- Finished one-off scripts, kept as a record
├── src/
│   ├── producers/       <- Kafka producers (EIA-930, PJM, Open-Meteo)
│   ├── consumers/       <- Kafka consumers -> TimescaleDB, plus table DDL
│   ├── dbt/             <- Feature engineering SQL models
│   ├── prefect/         <- Orchestration flows and deployments
│   ├── api/             <- FastAPI prediction service
│   └── dashboard/       <- Shiny dashboard
├── models/              <- LMP GNN notebook
├── notebooks/           <- EDA and exploration (0.NN-description.ipynb)
├── references/          <- Architecture, schema, decisions, experiment logs
├── reports/figures/     <- Generated figures
├── tests/               <- pytest, mirrors package structure
├── data/                <- raw / external / interim / processed (DVC-tracked)
├── docker-compose.yml   <- Full stack on the Mac Mini
├── Makefile             <- make install / data / features / test / lint / up
└── pyproject.toml       <- Package metadata and tool config
```

--------
