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

Apache Airflow will orchestrate the pipeline, while Terraform will manage the cloud infrastructure.

## Future Extensions

- Stream processing with Apache Kafka.
- Machine learning models.
- Additional analytical models.
- Advanced monitoring.
- CI/CD.

## Project Status

**In development — Phase 1: Project and Environment Setup.**

This project is being developed as a hands-on data engineering learning and portfolio project.