from datetime import datetime, timedelta, timezone, date
from google.cloud import storage
from dotenv import load_dotenv
import os
import logging
from common.manifests import load_manifest, save_manifest
from google.cloud import bigquery
from time import perf_counter

logger = logging.getLogger(__name__)

def load_to_staging(bq_client, bucket_name, source, current_day, run_id, table_id):
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
    )

    uri = (
        f"gs://{bucket_name}/silver/{source}/"
        f"year={current_day.year}/"
        f"month={current_day.month:02d}/"
        f"day={current_day.day:02d}/"
        f"run_id={run_id}/"
        "part-*.parquet"
    )

    load_job = bq_client.load_table_from_uri(
        uri,
        destination=table_id,
        job_config=job_config
    )

    load_job.result()

    return load_job

def create_target_table(bq_client, staging_table_id, target_table_id, primary_key):
    create_sql = f"""
        CREATE TABLE IF NOT EXISTS `{target_table_id}`
        PARTITION BY crash_date
        CLUSTER BY {primary_key}
        AS
        SELECT * REPLACE (
            DATETIME(crash_datetime, 'UTC') AS crash_datetime
        )
        FROM `{staging_table_id}`
        WHERE FALSE
    """

    bq_client.query(create_sql).result()

def merge_into_target(
    bq_client, staging_table_id, target_table_id,
    primary_key, update_columns, insert_columns, insert_values
):
    merge_sql = f"""
        MERGE `{target_table_id}` AS target
        USING (
            SELECT * REPLACE (
                DATETIME(crash_datetime, 'UTC') AS crash_datetime
            )
            FROM `{staging_table_id}`
        ) AS source
        ON target.{primary_key} = source.{primary_key}

        WHEN MATCHED
            AND source.source_updated_at > target.source_updated_at
        THEN UPDATE SET
            {update_columns}

        WHEN NOT MATCHED BY TARGET
        THEN INSERT ({insert_columns})
        VALUES ({insert_values})
    """

    merge_job = bq_client.query(merge_sql)
    merge_job.result()

    return merge_job

def run_loading(source, current_day, run_id):
    started_at = datetime.now(timezone.utc)
    started_clock = perf_counter()
    bucket = None

    metrics = {
        "staging_rows": None,
        "affected_rows": None,
        "load_job_id": None,
        "merge_job_id": None
    }

    logger.info(
        "Loading started | source=%s | date=%s | run_id=%s",
        source, current_day, run_id
    )

    try:
        load_dotenv()

        SOURCES = {
            "crashes": "collision_id",
            "person": "unique_id",
            "vehicles": "unique_id"
        }

        if source not in SOURCES:
            raise ValueError(f"Unknown source: {source}")

        project_id = os.getenv("GCP_PROJECT_ID")
        bucket_name = os.getenv("GCS_BUCKET_NAME")

        client = storage.Client(project=project_id)
        bucket = client.bucket(bucket_name)
        bq_client = bigquery.Client(project=project_id)

        manifest = load_manifest(
            source, bucket, current_day, run_id, "processing"
        )

        if manifest is None:
            raise ValueError("Processing manifest not found")

        if manifest["status"] != "success":
            raise ValueError("Processing was not successful")

        logger.info("Processing manifest validated")

        save_manifest(
            source, bucket, current_day, run_id,
            stage="loading",
            status="running",
            started_at=started_at,
            **metrics
        )

        manifest_date = date.fromisoformat(manifest["date"])

        staging_table_id = (
            f"{project_id}.nyc_accidents_silver.staging_{source}"
        )
        target_table_id = (
            f"{project_id}.nyc_accidents_silver.{source}"
        )

        logger.info(
            "Loading staging table | table=%s",
            staging_table_id
        )

        load_job = load_to_staging(
            bq_client,
            bucket_name,
            source,
            manifest_date,
            run_id,
            staging_table_id
        )

        metrics["staging_rows"] = load_job.output_rows
        metrics["load_job_id"] = load_job.job_id

        logger.info(
            "Staging loaded | rows=%s | job_id=%s",
            load_job.output_rows,
            load_job.job_id
        )

        primary_key = SOURCES[source]

        table = bq_client.get_table(staging_table_id)
        columns = [field.name for field in table.schema]

        update_columns = ",\n".join(
            f"{column} = source.{column}"
            for column in columns
            if column != primary_key
        )

        insert_columns = ", ".join(columns)

        insert_values = ", ".join(
            f"source.{column}"
            for column in columns
        )

        create_target_table(
            bq_client,
            staging_table_id,
            target_table_id,
            primary_key
        )

        logger.info(
            "Target table ready | table=%s",
            target_table_id
        )

        logger.info("Executing MERGE")

        merge_job = merge_into_target(
            bq_client,
            staging_table_id,
            target_table_id,
            primary_key,
            update_columns,
            insert_columns,
            insert_values
        )

        metrics["affected_rows"] = merge_job.num_dml_affected_rows
        metrics["merge_job_id"] = merge_job.job_id

        save_manifest(
            source, bucket, current_day, run_id,
            stage="loading",
            status="success",
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            **metrics
        )

        logger.info(
            "Loading completed | source=%s | run_id=%s | "
            "affected_rows=%s | duration=%.2fs",
            source,
            run_id,
            merge_job.num_dml_affected_rows,
            perf_counter() - started_clock
        )

        return merge_job

    except Exception as error:
        logger.exception(
            "Loading failed | source=%s | date=%s | run_id=%s",
            source, current_day, run_id
        )

        if bucket is not None:
            try:
                save_manifest(
                    source, bucket, current_day, run_id,
                    stage="loading",
                    status="failed",
                    started_at=started_at,
                    finished_at=datetime.now(timezone.utc),
                    error_message=str(error),
                    **metrics
                )
            except Exception:
                logger.exception("Cannot save failure manifest")

        raise