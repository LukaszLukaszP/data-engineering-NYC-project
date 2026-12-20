from datetime import date
from ingestion import ingest_data
import pytest
from unittest.mock import Mock


PAGINATION_ARGS = {
    "session": None,
    "date_from": "2026-12-01",
    "date_to": "2026-12-01",
    "id_name": "collision_id",
    "url": "https://example.test",
    "limit": 2
}

PAGE_1 = [
    {":updated_at": "2026-12-01T10:00:00Z", "collision_id": "1"},
    {":updated_at": "2026-12-01T10:00:00Z", "collision_id": "2"}
]

PAGE_2 = [
    {":updated_at": "2026-12-01T10:00:00Z", "collision_id": "3"}
]


def test_incremental_date_range(monkeypatch):
    monkeypatch.setattr(
        ingest_data,
        "load_watermark",
        lambda source, bucket: {
            "last_successful_date": "2026-12-15"
        }
    )

    start_day, end_day = ingest_data.get_incremental_date_range(
        source="crashes",
        bucket=None,
        initial_date="2026-01-01"
    )

    assert start_day == date(2026, 12, 16)

def test_incremental_without_watermark(monkeypatch):
    monkeypatch.setattr(
            ingest_data,
            "load_watermark",
            lambda source, bucket: None
        )
    
    start_day, end_day = ingest_data.get_incremental_date_range(
            source="crashes",
            bucket=None,
            initial_date="2026-01-01"
        )
    
    assert start_day == date(2026, 1, 1)

def test_fetch_pages_all_records(monkeypatch):
    mock = Mock(side_effect=[PAGE_1, PAGE_2])

    monkeypatch.setattr(ingest_data, "get_json", mock)

    pages = list(ingest_data.fetch_pages(**PAGINATION_ARGS))

    assert pages == [PAGE_1, PAGE_2]
    assert mock.call_count == 2

    second_call = mock.call_args_list[1].kwargs

    assert second_call["last_updated_at"] == "2026-12-01T10:00:00Z"
    assert second_call["last_id"] == "2"

def test_fetch_pages_empty_response(monkeypatch):
    mock = Mock(return_value=[])

    monkeypatch.setattr(ingest_data, "get_json", mock)

    pages = list(ingest_data.fetch_pages(**PAGINATION_ARGS))

    assert pages == []
    assert mock.call_count == 1

def test_fetch_pages_repeated_cursor(monkeypatch):
    mock = Mock(return_value=PAGE_1)

    monkeypatch.setattr(ingest_data, "get_json", mock)

    pages = ingest_data.fetch_pages(**PAGINATION_ARGS)

    assert next(pages) == PAGE_1

    with pytest.raises(RuntimeError, match="Pagination cursor did not advance"):
        next(pages)

def test_fetch_pages_exact_limit(monkeypatch):
    mock = Mock(side_effect=[PAGE_1, []])

    monkeypatch.setattr(ingest_data, "get_json", mock)

    pages = list(ingest_data.fetch_pages(**PAGINATION_ARGS))

    assert pages == [PAGE_1]
    assert mock.call_count == 2

@pytest.fixture
def ingestion_mocks(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    monkeypatch.setenv("GCP_PROJECT_ID", "test-project")
    monkeypatch.setenv("INGESTION_START_DATE", "2026-12-01")

    monkeypatch.setattr(ingest_data, "create_session", Mock())
    monkeypatch.setattr(ingest_data.storage, "Client", Mock())

    monkeypatch.setattr(
        ingest_data,
        "get_incremental_date_range",
        Mock(return_value=(date(2026, 12, 1), date(2026, 12, 1)))
    )

    mocks = Mock()
    mocks.fetch_pages.return_value = iter([PAGE_1])

    monkeypatch.setattr(ingest_data, "fetch_pages", mocks.fetch_pages)
    monkeypatch.setattr(ingest_data, "upload_to_gcs", mocks.upload_to_gcs)
    monkeypatch.setattr(ingest_data, "save_manifest", mocks.save_manifest)
    monkeypatch.setattr(ingest_data, "save_watermark", mocks.save_watermark)

    return mocks

def test_watermark_updated_after_success(ingestion_mocks):
    ingest_data.run_ingestion(
        sources=["crashes"],
        mode="incremental"
    )

    assert ingestion_mocks.save_watermark.call_count == 1

    operations = [call[0] for call in ingestion_mocks.mock_calls]

    assert operations == [
        "fetch_pages",
        "upload_to_gcs",
        "save_manifest",
        "save_watermark"
    ]

def test_watermark_not_updated_after_failure(ingestion_mocks):

    def failing_fetch_pages(*args, **kwargs):
        yield PAGE_1
        raise RuntimeError("API failure")

    ingestion_mocks.fetch_pages.side_effect = failing_fetch_pages

    with pytest.raises(RuntimeError, match="API failure"):
        ingest_data.run_ingestion(
            sources=["crashes"],
            mode="incremental"
        )

    ingestion_mocks.save_watermark.assert_not_called()

    assert ingestion_mocks.save_manifest.call_args.args[3] == "failed"

def test_manual_mode_does_not_update_watermark(ingestion_mocks):
    ingest_data.run_ingestion(
        date_from="2026-12-01",
        date_to="2026-12-01",
        sources=["crashes"],
        mode="manual"
    )

    ingestion_mocks.save_manifest.assert_called_once()
    ingestion_mocks.save_watermark.assert_not_called()