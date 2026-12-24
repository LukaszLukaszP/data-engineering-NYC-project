from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock
import json

import pytest

from loading import load_data
from common import manifests


CURRENT_DAY = date(2026, 12, 16)
RUN_ID = "test-run-id"
PROJECT_ID = "test-project"
BUCKET_NAME = "test-bucket"


@pytest.fixture
def dependencies(monkeypatch):
    monkeypatch.setenv("GCP_PROJECT_ID", PROJECT_ID)
    monkeypatch.setenv("GCS_BUCKET_NAME", BUCKET_NAME)
    monkeypatch.setattr(load_data, "load_dotenv", MagicMock())

    bucket = MagicMock()

    storage_client = MagicMock()
    storage_client.bucket.return_value = bucket

    bq_client = MagicMock()

    monkeypatch.setattr(
        load_data.storage, "Client",
        MagicMock(return_value=storage_client)
    )

    monkeypatch.setattr(
        load_data.bigquery, "Client",
        MagicMock(return_value=bq_client)
    )

    load_manifest = MagicMock(return_value={
        "status": "success",
        "date": CURRENT_DAY.isoformat()
    })

    save_manifest = MagicMock()

    load_job = MagicMock()
    load_job.output_rows = 245
    load_job.job_id = "load-job"

    merge_job = MagicMock()
    merge_job.num_dml_affected_rows = 245
    merge_job.job_id = "merge-job"

    load_staging = MagicMock(return_value=load_job)
    create_target = MagicMock()
    merge_target = MagicMock(return_value=merge_job)

    monkeypatch.setattr(load_data, "load_manifest", load_manifest)
    monkeypatch.setattr(load_data, "save_manifest", save_manifest)
    monkeypatch.setattr(load_data, "load_to_staging", load_staging)
    monkeypatch.setattr(load_data, "create_target_table", create_target)
    monkeypatch.setattr(load_data, "merge_into_target", merge_target)

    return SimpleNamespace(
        bucket=bucket,
        bq_client=bq_client,
        load_manifest=load_manifest,
        save_manifest=save_manifest,
        load_staging=load_staging,
        create_target=create_target,
        merge_target=merge_target,
        merge_job=merge_job
    )


def test_load_to_staging():
    bq_client = MagicMock()

    job = load_data.load_to_staging(
        bq_client,
        BUCKET_NAME,
        "crashes",
        CURRENT_DAY,
        RUN_ID,
        "test-project.silver.staging_crashes"
    )

    args, kwargs = bq_client.load_table_from_uri.call_args

    expected_uri = (
        "gs://test-bucket/silver/crashes/"
        "year=2026/month=12/day=16/"
        "run_id=test-run-id/part-*.parquet"
    )

    assert args[0] == expected_uri
    assert kwargs["job_config"].source_format == "PARQUET"
    assert kwargs["job_config"].write_disposition == "WRITE_TRUNCATE"

    job.result.assert_called_once()


def test_create_target_table():
    bq_client = MagicMock()

    load_data.create_target_table(
        bq_client,
        "test-project.silver.staging_crashes",
        "test-project.silver.crashes",
        "collision_id"
    )

    sql = bq_client.query.call_args.args[0]

    assert "CREATE TABLE IF NOT EXISTS" in sql
    assert "PARTITION BY crash_date" in sql
    assert "CLUSTER BY collision_id" in sql
    assert "WHERE FALSE" in sql

    bq_client.query.return_value.result.assert_called_once()


def test_merge_sql():
    bq_client = MagicMock()

    load_data.merge_into_target(
        bq_client,
        "test-project.silver.staging_vehicles",
        "test-project.silver.vehicles",
        "unique_id",
        "source_updated_at = source.source_updated_at",
        "unique_id, source_updated_at",
        "source.unique_id, source.source_updated_at"
    )

    sql = bq_client.query.call_args.args[0]

    assert "target.unique_id = source.unique_id" in sql
    assert "source.source_updated_at > target.source_updated_at" in sql
    assert "WHEN NOT MATCHED BY TARGET" in sql
    assert "staging_vehicles" in sql

    bq_client.query.return_value.result.assert_called_once()


@pytest.mark.parametrize(
    "source, primary_key",
    [
        ("crashes", "collision_id"),
        ("vehicles", "unique_id"),
        ("person", "unique_id")
    ]
)
def test_successful_loading(dependencies, source, primary_key):
    d = dependencies

    d.bq_client.get_table.return_value.schema = [
        SimpleNamespace(name=primary_key),
        SimpleNamespace(name="source_updated_at"),
        SimpleNamespace(name="crash_datetime")
    ]

    result = load_data.run_loading(
        source, CURRENT_DAY, RUN_ID
    )

    assert result is d.merge_job

    staging_table = (
        f"{PROJECT_ID}.nyc_accidents_silver.staging_{source}"
    )

    target_table = (
        f"{PROJECT_ID}.nyc_accidents_silver.{source}"
    )

    d.load_staging.assert_called_once_with(
        d.bq_client,
        BUCKET_NAME,
        source,
        CURRENT_DAY,
        RUN_ID,
        staging_table
    )

    d.create_target.assert_called_once_with(
        d.bq_client,
        staging_table,
        target_table,
        primary_key
    )

    merge_args = d.merge_target.call_args.args

    assert merge_args[3] == primary_key
    assert f"{primary_key} = source.{primary_key}" not in merge_args[4]
    assert primary_key in merge_args[5]

    statuses = [
        call.kwargs["status"]
        for call in d.save_manifest.call_args_list
    ]

    assert statuses == ["running", "success"]

    final_manifest = d.save_manifest.call_args.kwargs

    assert final_manifest["staging_rows"] == 245
    assert final_manifest["affected_rows"] == 245
    assert final_manifest["stage"] == "loading"


@pytest.mark.parametrize(
    "manifest",
    [
        None,
        {"status": "failed"}
    ]
)
def test_invalid_processing_manifest(dependencies, manifest):
    d = dependencies
    d.load_manifest.return_value = manifest

    with pytest.raises(ValueError):
        load_data.run_loading("crashes", CURRENT_DAY, RUN_ID)

    d.load_staging.assert_not_called()
    d.merge_target.assert_not_called()

    assert d.save_manifest.call_args.kwargs["status"] == "failed"


@pytest.mark.parametrize(
    "operation",
    ["load_staging", "merge_target"]
)
def test_loading_failure(dependencies, operation):
    d = dependencies

    d.bq_client.get_table.return_value.schema = [
        SimpleNamespace(name="collision_id"),
        SimpleNamespace(name="source_updated_at"),
        SimpleNamespace(name="crash_datetime")
    ]

    getattr(d, operation).side_effect = RuntimeError("Test failure")

    with pytest.raises(RuntimeError, match="Test failure"):
        load_data.run_loading("crashes", CURRENT_DAY, RUN_ID)

    final_manifest = d.save_manifest.call_args.kwargs

    assert final_manifest["status"] == "failed"
    assert final_manifest["error_message"] == "Test failure"


def test_save_loading_manifest():
    bucket = MagicMock()

    manifests.save_manifest(
        source="crashes",
        bucket=bucket,
        current_day=CURRENT_DAY,
        run_id=RUN_ID,
        stage="loading",
        status="success",
        started_at=datetime.now(timezone.utc),
        affected_rows=245
    )

    bucket.blob.assert_called_once_with(
        "metadata/loading/crashes/"
        "year=2026/month=12/day=16/"
        "run_id=test-run-id/manifest.json"
    )

    uploaded_json = (
        bucket.blob.return_value
        .upload_from_string.call_args.args[0]
    )

    manifest = json.loads(uploaded_json)

    assert manifest["status"] == "success"
    assert manifest["affected_rows"] == 245
    assert manifest["run_id"] == RUN_ID