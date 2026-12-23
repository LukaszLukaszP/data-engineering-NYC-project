import json
from datetime import date, datetime, timezone
from google.cloud import storage
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pathlib import Path
from dotenv import load_dotenv
import os
from pyspark.sql.window import Window
import logging
from time import perf_counter

logger = logging.getLogger(__name__)


def create_spark_session():
    connector_path = (
        Path.home()
        / ".local/share/nyc-road-safety/jars"
        / "gcs-connector-3.1.21-shaded.jar"
    )

    spark = (
        SparkSession.builder
        .appName("NYC Bronze Exploration")
        .master("local[2]")
        .config("spark.jars", str(connector_path))
        .config(
            "spark.hadoop.fs.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"
        )
        .config(
            "spark.hadoop.fs.AbstractFileSystem.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"
        )
        .config(
            "spark.hadoop.fs.gs.auth.type",
            "APPLICATION_DEFAULT"
        )
        .getOrCreate()
    )

    return spark

def load_manifest(source, bucket, current_day, run_id):
    path = (
            f"metadata/ingestion/{source}/"
            f"year={current_day.year}/"
            f"month={current_day.month:02d}/"
            f"day={current_day.day:02d}/"
            f"run_id={run_id}/"
            "manifest.json"
        )
    blob = bucket.blob(path)

    if not blob.exists():
        return None

    data = blob.download_as_text()
    return json.loads(data)

bronze_schema = StructType([
    StructField(":updated_at", StringType()),
    StructField("borough", StringType()),
    StructField("collision_id", StringType()),
    StructField("contributing_factor_vehicle_1", StringType()),
    StructField("contributing_factor_vehicle_2", StringType()),
    StructField("contributing_factor_vehicle_3", StringType()),
    StructField("contributing_factor_vehicle_4", StringType()),
    StructField("contributing_factor_vehicle_5", StringType()),
    StructField("crash_date", StringType()),
    StructField("crash_time", StringType()),
    StructField("cross_street_name", StringType()),
    StructField("latitude", StringType()),
    StructField("location", StructType([
        StructField("human_address", StringType()),
        StructField("latitude", StringType()),
        StructField("longitude", StringType())
    ])),
    StructField("longitude", StringType()),
    StructField("number_of_cyclist_injured", StringType()),
    StructField("number_of_cyclist_killed", StringType()),
    StructField("number_of_motorist_injured", StringType()),
    StructField("number_of_motorist_killed", StringType()),
    StructField("number_of_pedestrians_injured", StringType()),
    StructField("number_of_pedestrians_killed", StringType()),
    StructField("number_of_persons_injured", StringType()),
    StructField("number_of_persons_killed", StringType()),
    StructField("off_street_name", StringType()),
    StructField("on_street_name", StringType()),
    StructField("vehicle_type_code1", StringType()),
    StructField("vehicle_type_code2", StringType()),
    StructField("vehicle_type_code_3", StringType()),
    StructField("vehicle_type_code_4", StringType()),
    StructField("vehicle_type_code_5", StringType()),
    StructField("zip_code", StringType())
])

def read_bronze(spark, manifest, bucket_name, schema):

    if manifest is None:
        raise ValueError("Manifest not found")

    if manifest["status"] != "success":
        raise ValueError("Ingestion was not successful")

    if manifest["files_count"] == 0:
        if manifest["records_count"] != 0:
            raise ValueError("Inconsistent manifest")

        return spark.createDataFrame([], schema)
    
    manifest_date = date.fromisoformat(manifest["date"])
    year = str(manifest_date.year)
    month = f"{manifest_date.month:02d}"
    day = f"{manifest_date.day:02d}"
    source = manifest["source"]
    run_id = manifest["run_id"]
    path = f"gs://{bucket_name}/bronze/{source}/year={year}/month={month}/day={day}/run_id={run_id}"

    paths = [path + f"/page_{element:04d}.json" for element in range(1, int(manifest["files_count"]) + 1)]

    df_from_bronze = spark.read.schema(schema).json(
        paths,
        multiLine=True
    )

    actual_count = df_from_bronze.count()
    expected_count = manifest["records_count"]

    if actual_count != expected_count:
        raise ValueError(
            f"Record count mismatch: expected {expected_count}, got {actual_count}"
        )
    return df_from_bronze

def transform_crashes(df):
    column_types = {
        "crash_date": "date",
        ":updated_at": "timestamp",
        "crash_time": "string",
        "number_of_cyclist_injured": "integer",
        "number_of_cyclist_killed": "integer",
        "number_of_motorist_injured": "integer",
        "number_of_motorist_killed": "integer",
        "number_of_pedestrians_injured": "integer",
        "number_of_pedestrians_killed": "integer",
        "number_of_persons_injured": "integer",
        "number_of_persons_killed": "integer",
        "latitude": "double",
        "longitude": "double"
    }

    df_type = df.withColumns({
        key: F.col(key).cast(value)
        for key, value in column_types.items()
    }).withColumnRenamed(":updated_at", "source_updated_at")

    df_type = df_type.withColumn(
        "crash_datetime",
        F.concat(
            F.col("crash_date").cast("string"),
            F.lit(" "),
            F.col("crash_time")
        ).cast("timestamp_ntz")
    )

    valid_condition = (
    F.col("collision_id").isNotNull() &
    F.col("source_updated_at").isNotNull()
)

    df_valid = df_type.where(valid_condition)
    df_invalid = df_type.where(~valid_condition)

    df_clean = df_valid.withColumns({
        key: F.when(F.col(key) < 0, F.lit(None)).otherwise(F.col(key))
        for key in df_valid.columns
        if key.startswith("number_of_")
    })

    df_clean = df_clean.withColumn(
        "latitude",
        F.when(F.col("latitude").between(-90, 90), F.col("latitude")).otherwise(F.lit(None))
    )

    df_clean = df_clean.withColumn(
        "longitude",
        F.when(F.col("longitude").between(-180, 180), F.col("longitude")).otherwise(F.lit(None))
    )

    window = Window.partitionBy("collision_id").orderBy(
        F.desc("source_updated_at")
    )

    df_deduplicated = (
        df_clean
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    return df_deduplicated, df_invalid

def write_parquet(df, manifest, bucket_name, layer):
    manifest_date = date.fromisoformat(manifest["date"])
    year = str(manifest_date.year)
    month = f"{manifest_date.month:02d}"
    day = f"{manifest_date.day:02d}"
    source = manifest["source"]
    run_id = manifest["run_id"]
    path = f"gs://{bucket_name}/{layer}/{source}/year={year}/month={month}/day={day}/run_id={run_id}/"

    logger.info("Writing Parquet | layer=%s | path=%s", layer, path)

    df.write.mode("overwrite").parquet(path)

    logger.info("Parquet saved | layer=%s | path=%s", layer, path)

def upload_to_gcs(data, bucket, object_name):
    blob = bucket.blob(object_name)
    json_data = json.dumps(data)

    blob.upload_from_string(
        json_data,
        content_type="application/json"
    )

def save_processing_manifest(
        bucket, source, current_day, run_id,
        status, started_at, finished_at=None,
        error_message=None
    ):
    manifest = {
        "run_id": str(run_id),
        "source": source,
        "date": current_day.strftime("%Y-%m-%d"),
        "status": status,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat() if finished_at is not None else None,
        "error_message": error_message
    }
    
    path = (
        f"metadata/processing/{source}/"
        f"year={current_day.year}/"
        f"month={current_day.month:02d}/"
        f"day={current_day.day:02d}/"
        f"run_id={run_id}/"
        "manifest.json"
    )
    upload_to_gcs(
        manifest,
        bucket,
        path
    )

def run_processing(source, current_day, run_id):
    bucket = None

    if source != "crashes":
        raise ValueError(f"Unsupported source: {source}")

    load_dotenv()

    started_at = datetime.now(timezone.utc)
    started_clock = perf_counter()
    spark = None

    logger.info(
        "Processing started | source=%s | date=%s | run_id=%s",
        source, current_day, run_id
    )

    try:
        spark = create_spark_session()

        client = storage.Client(project=os.getenv("GCP_PROJECT_ID"))
        bucket_name = os.getenv("GCS_BUCKET_NAME")
        bucket = client.bucket(bucket_name)

        manifest = load_manifest(source, bucket, current_day, run_id)

        df_bronze = read_bronze(
            spark, manifest, bucket_name, bronze_schema
        )

        logger.info(
            "Bronze validated | records=%s",
            manifest["records_count"]
        )

        df_silver, df_rejected = transform_crashes(df_bronze)

        logger.info("Transformations prepared")

        save_processing_manifest(
            bucket, source, current_day, run_id,
            "running", started_at, finished_at=None,
            error_message=None
        )

        write_parquet(df_silver, manifest, bucket_name, "silver")
        write_parquet(df_rejected, manifest, bucket_name, "quarantine")

        save_processing_manifest(
            bucket, source, current_day, run_id,
            "success", started_at, finished_at=datetime.now(timezone.utc),
            error_message=None
        )

        logger.info(
                    "Processing completed | run_id=%s | duration=%.2fs",
                    run_id, perf_counter() - started_clock
                )

    except Exception as error:
        logger.exception(
            "Processing failed | source=%s | date=%s | run_id=%s",
            source, current_day, run_id
        )

        if bucket is not None:
            try:
                save_processing_manifest(
                    bucket, source, current_day, run_id,
                    status="failed",
                    started_at=started_at,
                    finished_at=datetime.now(timezone.utc),
                    error_message=str(error)
                )
            except Exception:
                logger.exception("Cannot save failure manifest")

        raise

    finally:
        if spark is not None:
            spark.stop()