# NYC Road Safety Data Platform

## Project Overview

An end-to-end data engineering project based on New York City motor vehicle collision data.

The project focuses on building an automated data platform covering the entire data lifecycle, from data ingestion and processing to data warehousing, analytical modeling, and visualization.

The platform is designed to support multiple analytical use cases and future extensions, such as stream processing and machine learning.

## Project Objectives

- Build an automated batch data pipeline.
- Implement incremental data loading.
- Store raw and processed data in separate layers.
- Ensure data quality and consistency.
- Build a cloud-based data warehouse.
- Create reusable analytical models for different use cases.
- Visualize data insights using a BI tool.
- Ensure infrastructure and environment reproducibility.
- Enable future extensions with streaming and machine learning.

## Data Sources

The project uses publicly available data from NYC Open Data:

- [Motor Vehicle Collisions — Crashes](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95)
- [Motor Vehicle Collisions — Vehicles](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Vehicles/bm4k-52h4)
- [Motor Vehicle Collisions — Person](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Person/f55k-p6yu)

## Technology Stack

| Technology | Purpose |
|---|---|
| Docker & Docker Compose | Containerization and local environment |
| Terraform | Infrastructure as Code |
| Google Cloud Platform | Cloud infrastructure |
| Google Cloud Storage | Data lake |
| Python | Data ingestion from REST API |
| PySpark | Data processing and transformation |
| JSON | Raw data format |
| Parquet | Processed data format |
| BigQuery | Data warehouse |
| SQL | Data transformation and analysis |
| dbt | Analytical data modeling |
| Apache Airflow | Workflow orchestration |
| PostgreSQL | Airflow metadata database |
| Git & GitHub | Version control |
| BI Tool (TBD) | Data visualization |

## Architecture

The platform follows an architecture inspired by the Medallion Architecture:

**NYC Open Data API → Python → GCS Bronze (JSON) → PySpark → GCS Silver (Parquet) → BigQuery → dbt → Gold (BigQuery) → BI Dashboard**

- **Bronze:** Raw source data.
- **Silver:** Cleaned, validated, and standardized data.
- **Gold:** Analytical models designed for different use cases.

Apache Airflow orchestrates incremental ingestion, manifest discovery, dynamically mapped Spark processing and BigQuery loading, followed by dbt Core. Terraform manages the data lake and warehouse infrastructure. The runtime has been deployed on a Compute Engine VM using Docker Compose and an attached service account.

```mermaid
flowchart TD
 A[NYC Open Data API] --> B[Python ingestion]
 B --> C[GCS Bronze JSON]
 C --> D[PySpark validation and deduplication]
 D --> E[GCS Silver Parquet]
 D --> Q[GCS Quarantine]
 E --> F[BigQuery staging and MERGE]
 F --> G[BigQuery Silver]
 G --> H[dbt Core]
 H --> I[BigQuery Gold]
 I -.-> J[BI dashboard - planned]
 K[Airflow on Compute Engine] -.-> B
 K -.-> D
 K -.-> F
 K -.-> H
 B --> M[GCS manifests and watermarks]
 M -.-> K
```

## Pipeline behavior

- Incremental ingestion uses source update timestamps and daily watermarks; historical backfill uses crash dates and monthly batches.
- Cursor pagination uses update timestamp and source record ID. Successful backfill batches are skipped on restart.
- Spark applies explicit schemas, type conversion, validation and primary-key deduplication. Rejected records are stored separately.
- BigQuery MERGE inserts new records and updates records with newer source timestamps. Shared staging tables require serialized loading.
- dbt builds 15 staging, intermediate, dimensional, fact and aggregate models. Gold currently uses full rebuilds.
- Airflow uses dynamic task mapping, retries and persistent GCS manifests to resume unfinished work. Historical ingestion is currently launched separately.

## Validation and analytics

See [validation queries](docs/validation.sql) and [dashboard plan](docs/dashboard-plan.md). The January 2022 pilot ingested 50,841 records across 52 JSON files. Full historical reconciliation remains pending.

## Future Extensions

- Stream processing with Apache Kafka.
- Machine learning models.
- Additional analytical models.
- Advanced monitoring.
- CI/CD.

## Project Status

**In development — cloud deployment and historical backfill.**

Local end-to-end execution and cloud connectivity tests have succeeded. Historical ingestion for 2022–2026 is underway; full historical processing, reconciliation, scheduled operation, controlled failure testing and BI visualization remain pending.

This is a portfolio deployment, not a production-hardened or highly available Airflow installation. Spark runs locally on a single VM. Source deletions and late-arriving changes require further investigation.

This project is being developed as a hands-on data engineering learning and portfolio project.