from datetime import datetime, timedelta, timezone, date
import requests
from google.cloud import storage
import json
import uuid
import logging
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import os
from calendar import monthrange
from common.manifests import is_backfill_batch_completed

logger = logging.getLogger(__name__)

def generate_batch_ranges(start_day, end_day, frequency="daily"):
    if frequency not in ("daily", "monthly"):
        raise ValueError(f"Unknown frequency: {frequency}")

    current_day = start_day

    while current_day <= end_day:
        if frequency == "daily":
            batch_end = current_day

        elif frequency == "monthly":
            last_day = monthrange(
                current_day.year,
                current_day.month
            )[1]

            batch_end = current_day.replace(day=last_day)

        batch_end = min(batch_end, end_day)

        yield current_day, batch_end

        current_day = batch_end + timedelta(days=1)

def create_session():
    session = requests.Session()

    retry_strategy = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
        raise_on_status=False
    )

    adapter = HTTPAdapter(max_retries=retry_strategy)

    session.mount("https://", adapter)
    session.mount("http://", adapter)

    return session

def save_watermark(run_id, source, current_day, bucket):
    watermark = {
        "source": source,
        "last_successful_date": current_day.strftime("%Y-%m-%d"),
        "run_id": str(run_id)
    }
    path = (
        f"metadata/watermarks/"
        f"{source}.json"
    )
    upload_to_gcs(
        watermark,
        bucket,
        path
    )

def load_watermark(source, bucket):
    path = f"metadata/watermarks/{source}.json"
    blob = bucket.blob(path)

    if not blob.exists():
        return None

    data = blob.download_as_text()
    return json.loads(data)

def get_incremental_date_range(source, bucket, initial_date):
    watermark = load_watermark(source, bucket)
    if watermark is not None:
        start_day = date.fromisoformat(watermark["last_successful_date"]) + timedelta(days=1)
    else:
        start_day = date.fromisoformat(initial_date)
    end_day = datetime.now(timezone.utc).date() - timedelta(days=1)
    return start_day, end_day

def get_json(session, date_from, date_to, id_name, url,
             limit=1000, last_updated_at=None, last_id=None, timeout=30, filter_column=":updated_at"):
    date_from = datetime.strptime(date_from, "%Y-%m-%d").isoformat()
    date_to = (datetime.strptime(date_to, "%Y-%m-%d") + timedelta(days=1)).isoformat()


    where = (
        f"{filter_column} >= '{date_from}' "
        f"AND {filter_column} < '{date_to}'"
    )

    if last_updated_at is not None and last_id is not None:
        where += (
            f" AND (:updated_at > '{last_updated_at}' "
            f"OR (:updated_at = '{last_updated_at}' "
            f"AND {id_name} > '{last_id}'))"
        )
    params = {
        "$select": "*,:updated_at",
        "$where": where,
        "$order": f":updated_at ASC, {id_name} ASC",
        "$limit": limit
    }
    response = session.get(url, params=params, timeout=timeout)
    response.raise_for_status()

    return response.json()

def fetch_pages(session, date_from, date_to, id_name, url,
                limit=1000, timeout=30, filter_column=":updated_at"):

    last_updated_at = None
    last_id = None

    while True:
        data = get_json(
            session=session,
            date_from=date_from,
            date_to=date_to,
            id_name=id_name,
            url=url,
            limit=limit,
            last_updated_at=last_updated_at,
            last_id=last_id,
            timeout=timeout,
            filter_column=filter_column
        )

        if not data:
            return

        last_record = data[-1]

        new_updated_at = last_record[":updated_at"]
        new_id = last_record[id_name]

        if new_updated_at == last_updated_at and new_id == last_id:
            raise RuntimeError("Pagination cursor did not advance")

        last_updated_at = new_updated_at
        last_id = new_id

        yield data

        if len(data) < limit:
            return

def upload_to_gcs(data, bucket, object_name):
    blob = bucket.blob(object_name)
    json_data = json.dumps(data)

    blob.upload_from_string(
        json_data,
        content_type="application/json"
    )

def save_manifest(run_id, source, current_day, status, files_count, 
                  records_count, started_at, finished_at, bucket, error_message=None, 
                  batch_end=None, mode="manual"):
    manifest = {
        "run_id": str(run_id),
        "source": source,
        "date": current_day.strftime("%Y-%m-%d"),
        "status": status,
        "files_count": files_count,
        "records_count": records_count,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "error_message": error_message,
        "mode": mode,
        "date_from": current_day.isoformat(),
        "date_to": (batch_end or current_day).isoformat()
    }
    
    path = (
        f"metadata/ingestion/{source}/"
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

def run_ingestion(date_from=None, date_to=None, sources=None, mode="manual"):
    run_id = uuid.uuid4()
    bucket_name = os.getenv("GCS_BUCKET_NAME")
    project_id = os.getenv("GCP_PROJECT_ID")

    if not bucket_name:
        raise ValueError("GCS_BUCKET_NAME environment variable is missing")

    if not project_id:
        raise ValueError("GCP_PROJECT_ID environment variable is missing")
    
    limit = 1000
    timeout = 30

    


    sources_dict = {
        "crashes": {
            "id_name": "collision_id",
            "url": "h9gi-nx95"
        },
        "vehicles": {
            "id_name": "unique_id",
            "url": "bm4k-52h4"
        },
        "person": {
            "id_name": "unique_id",
            "url": "f55k-p6yu"
        }
    }

    if not sources:
        raise ValueError("sources are empty")

    for source in sources:
            if source not in sources_dict:
                raise ValueError(f"Unknown source: {source}")

    sources_dict = {source: sources_dict[source] for source in sources}

    if mode not in ("manual", "incremental", "backfill"):
        raise ValueError(f"Unknown ingestion mode: {mode}")

    if mode in ("manual", "backfill"):
        if not date_from or not date_to:
            raise ValueError(f"{mode} mode requires date_from and date_to")

    if mode == "incremental":
        initial_date = os.getenv("INGESTION_START_DATE")

        if not initial_date:
            raise ValueError("INGESTION_START_DATE environment variable is missing")

    session = create_session()
    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)

    logger.info(
        "Ingestion started | run_id=%s | date_from=%s | date_to=%s | sources=%s",
        run_id, date_from, date_to, sources
    )

    for source, config in sources_dict.items():
        id_name = config["id_name"]
        base_url = f"https://data.cityofnewyork.us/resource/{config["url"]}.json"

        if mode in ("manual", "backfill"):
            start_day = date.fromisoformat(date_from)
            end_day = date.fromisoformat(date_to)
            
            if end_day < start_day:
                raise ValueError("date_to cannot be earlier than date_from")
        elif mode == "incremental":
            start_day, end_day = get_incremental_date_range(source, bucket, initial_date)

        if start_day > end_day:
            logger.info("No new days to process | source=%s", source)
            continue
        frequency = "monthly" if mode == "backfill" else "daily"
        filter_column = "crash_date" if mode == "backfill" else ":updated_at"

        for current_day, batch_end in generate_batch_ranges(
            start_day, end_day, frequency
        ):
            if mode == "backfill" and is_backfill_batch_completed(
                bucket, source, current_day, batch_end
            ):
                logger.info(
                    "Backfill batch already completed | "
                    "source=%s | date_from=%s | date_to=%s",
                    source, current_day, batch_end
                )
                continue

            files_count = 0
            records_count = 0
            started_at = datetime.now(timezone.utc)
            logger.info(
                "Processing source=%s | mode=%s | date_from=%s | date_to=%s",
                source, mode, current_day, batch_end
            )
            try:
                for number, page in enumerate(fetch_pages(
                        session,
                        date_from=current_day.isoformat(),
                        date_to=batch_end.isoformat(),
                        id_name=id_name,
                        url=base_url,
                        limit=limit,
                        timeout=timeout,
                        filter_column=filter_column
                    ),
                    start=1):

                    
                    path = (
                        f"bronze/{source}/"
                        f"year={current_day.year}/"
                        f"month={current_day.month:02d}/"
                        f"day={current_day.day:02d}/"
                        f"run_id={run_id}/"
                        f"page_{number:04d}.json"
                    )
                    upload_to_gcs(
                        page,
                        bucket,
                        path
                    )
                    records_count = records_count + len(page)
                    files_count = number
                    logger.debug(
                        "Page uploaded | source=%s | page=%s | records=%s",
                        source, number, len(page)
                    )

            except Exception as error:
                logger.exception(
                    "Ingestion failed | source=%s | date=%s | run_id=%s",
                    source, current_day.strftime("%Y-%m-%d"), run_id
                )

                try:
                    status = "failed"
                    finished_at = datetime.now(timezone.utc)

                    save_manifest(
                        run_id, source, current_day, status,
                        files_count, records_count, started_at,
                        finished_at, bucket, error_message=str(error),
                        batch_end=batch_end, mode=mode
                    )

                except Exception:
                    logger.exception("Cannot save failure manifest")

                raise

            else:
                status = "success"
                finished_at = datetime.now(timezone.utc)

                save_manifest(
                    run_id, source, current_day, status,
                    files_count, records_count, started_at,
                    finished_at, bucket,
                    batch_end=batch_end, mode=mode
                )

                if mode == "incremental":
                    save_watermark(run_id, source, current_day, bucket)

                logger.info(
                    "Ingestion successful | source=%s | date=%s | files=%s | records=%s | duration=%.2fs",
                    source,
                    current_day.strftime("%Y-%m-%d"),
                    files_count,
                    records_count,
                    (finished_at - started_at).total_seconds()
                )

    logger.info("Ingestion completed | run_id=%s", run_id)

