# PulseETL — Data Quality & Transformation Platform

A Python data quality pipeline for e-commerce events, with normalization, schema validation, deduplication and anomaly detection. The public workspace lets users process isolated JSON batches through the actual transform stages.

**Current status:** Live bounded data-quality workspace; Kafka, warehouse and orchestration components are not deployed in the public demo.

[Deployment and verification map](https://github.com/HasnainChavhan/HasnainChavhan.github.io/blob/main/docs/DEPLOYMENT_STATUS.md)
Real-Time E-commerce ETL Data Pipeline

![Python](https://img.shields.io/badge/Python-3.9+-blue.svg)
![Airflow](https://img.shields.io/badge/Airflow-2.x-green.svg)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-14-blue.svg)
![dbt](https://img.shields.io/badge/dbt-Core-orange.svg)

## Interactive transform sandbox

[Open the live workspace](https://pulse-etl-workspace.onrender.com/) · [API docs](https://pulse-etl-workspace.onrender.com/docs).

Try the bounded Python normalization, validation, deduplication and anomaly detection workspace locally. [Setup and safety limits](docs/TRANSFORM_DEMO.md). This sandbox does not persist records or run Kafka/PostgreSQL.

## Architecture
```
[External Sources] -> (Extract) -> [Staging Data] -> (Transform) -> [Clean Data] -> (Load) -> [PostgreSQL DWH] -> (dbt) -> [Data Marts]
```

## Features
- E-commerce fake data generation
- Data quality validation with Great Expectations
- Robust transformation using Pandas
- Upsert logic for loading into PostgreSQL
- dbt models for mart creation
- Fully orchestrated via Apache Airflow

## Setup
1. Copy `.env.example` to `.env` and fill variables.
2. Run `docker-compose up -d`.
3. Access Airflow UI at `http://localhost:8080`.
