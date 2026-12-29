FROM apache/airflow:3.4.1-python3.12

COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /uvx /usr/local/bin/

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

RUN ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

ENV JAVA_HOME=/opt/java

USER airflow

# Project dependencies
RUN mkdir -p /opt/airflow/nyc-runtime

COPY --chown=airflow:root pyproject.toml uv.lock /opt/airflow/nyc-runtime/

RUN uv sync \
    --project /opt/airflow/nyc-runtime \
    --python 3.12 \
    --locked \
    --no-dev \
    --no-install-project

# Separate dbt environment
RUN uv venv --python 3.12 /opt/airflow/dbt-venv \
    && uv pip install \
       --python /opt/airflow/dbt-venv/bin/python \
       dbt-core==1.12.8 \
       dbt-bigquery==1.12.5