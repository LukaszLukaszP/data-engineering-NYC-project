from airflow.sdk import dag, task
import pendulum
from datetime import timedelta


@dag(
    schedule="0 8 * * *",,
    start_date=pendulum.datetime(2026, 12, 29, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10)
    }
)
def nyc_road_safety_pipeline():

    @task.external_python(
        python="/opt/airflow/nyc-runtime/.venv/bin/python",
        expect_airflow=False
    )
    def get_pending_batches():
        import os
        from google.cloud import storage
        from common.manifests import discover_pending_batches

        client = storage.Client(project=os.getenv("GCP_PROJECT_ID"))
        bucket = client.bucket(os.getenv("GCS_BUCKET_NAME"))

        pending = discover_pending_batches(
            bucket,
            ["crashes", "vehicles", "person"]
        )

        print("Pending batches:", len(pending))
        print(pending[:5])

        print("Pending batches:", len(pending))

        return pending

    @task.external_python(
        python="/opt/airflow/nyc-runtime/.venv/bin/python",
        expect_airflow=False,
        max_active_tis_per_dag=1
    )
    def process_batch(batch):
        import os
        from datetime import date
        from google.cloud import storage
        import logging
        from common.manifests import is_stage_successful
        from processing.process_data import run_processing

        logging.basicConfig(level=logging.INFO)

        client = storage.Client(project=os.getenv("GCP_PROJECT_ID"))
        bucket = client.bucket(os.getenv("GCS_BUCKET_NAME"))

        if not is_stage_successful(bucket, batch, "processing"):
            run_processing(
                source=batch["source"],
                current_day=date.fromisoformat(batch["date"]),
                run_id=batch["run_id"]
            )
        else:
            print("Batch already processed:", batch)

        return batch

    @task.external_python(
        python="/opt/airflow/nyc-runtime/.venv/bin/python",
        expect_airflow=False,
        max_active_tis_per_dag=1
    )
    def load_batch(batch):
        import os
        from datetime import date
        from google.cloud import storage
        import logging
        from common.manifests import is_stage_successful
        from loading.load_data import run_loading

        logging.basicConfig(level=logging.INFO)

        client = storage.Client(project=os.getenv("GCP_PROJECT_ID"))
        bucket = client.bucket(os.getenv("GCS_BUCKET_NAME"))

        if not is_stage_successful(bucket, batch, "loading"):
            run_loading(
                source=batch["source"],
                current_day=date.fromisoformat(batch["date"]),
                run_id=batch["run_id"]
            )
        else:
            print("Batch already loaded:", batch)

        return batch

    @task(trigger_rule="none_failed")
    def build_gold():
        import subprocess

        dbt = "/opt/airflow/dbt-venv/bin/dbt"
        project_dir = "/opt/nyc-project/dbt"

        subprocess.run(
            [dbt, "deps"],
            cwd=project_dir,
            check=True
        )

        subprocess.run(
            [dbt, "build", "--target", "prod"],
            cwd=project_dir,
            check=True
        )

    @task.external_python(
        python="/opt/airflow/nyc-runtime/.venv/bin/python",
        expect_airflow=False
    )
    def ingest_data():
        import logging
        from ingestion.ingest_data import run_ingestion

        logging.basicConfig(level=logging.INFO)

        run_ingestion(
            sources=["crashes", "vehicles", "person"],
            mode="incremental"
        )

        

    ingestion = ingest_data()
    pending_batches = get_pending_batches()
    processed_batches = process_batch.expand(batch=pending_batches)
    loaded_batches = load_batch.expand(batch=processed_batches)
    gold = build_gold()

    ingestion >> pending_batches
    loaded_batches >> gold

nyc_road_safety_pipeline()