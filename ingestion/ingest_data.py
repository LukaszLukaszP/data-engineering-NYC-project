from datetime import datetime, timedelta, timezone
import requests
from google.cloud import storage
import json
import uuid

def get_json(session, date_from, date_to, id_name, url, limit=1000, offset=0, timeout=30):
    date_from = datetime.strptime(date_from, "%Y-%m-%d").isoformat()
    date_to = (datetime.strptime(date_to, "%Y-%m-%d") + timedelta(days=1)).isoformat()

    params = {
        "$select": "*,:updated_at",
        "$where": f":updated_at >= '{date_from}' and :updated_at < '{date_to}'",
        "$order": f":updated_at ASC, {id_name} ASC",
        "$limit": limit,
        "$offset": offset
    }
    response = session.get(url, params=params, timeout=timeout)
    response.raise_for_status()

    return response.json()

def fetch_pages(session, date_from, date_to, id_name, url, limit=1000, offset=0, timeout=30):
    while True:
        data = get_json(session, date_from, date_to, id_name, url, limit, offset, timeout)
        if not data:
            return

        yield data
        offset = offset + limit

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
                  records_count, started_at, finished_at, bucket, error_message=None):
    manifest = {
        "run_id": str(run_id),
        "source": source,
        "date": current_day.strftime("%Y-%m-%d"),
        "status": status,
        "files_count": files_count,
        "records_count": records_count,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "error_message": error_message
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

def run_ingestion(date_from, date_to, sources):
    run_id = uuid.uuid4()
    bucket_name = "nyc-road-safety-data-lake"
    limit = 1000
    offset = 0
    timeout = 30

    start_day = datetime.strptime(date_from, "%Y-%m-%d")
    end_day = datetime.strptime(date_to, "%Y-%m-%d")
    
    if end_day < start_day:
        raise ValueError("date_to cannot be earlier than date_from")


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

    session = requests.Session()
    client = storage.Client()
    bucket = client.bucket(bucket_name)

    for source, config in sources_dict.items():
        id_name = config["id_name"]
        base_url = f"https://data.cityofnewyork.us/resource/{config["url"]}.json"

        current_day = start_day
        while current_day <= end_day:
            files_count = 0
            records_count = 0
            started_at = datetime.now(timezone.utc)
            try:
                for number, page in enumerate(fetch_pages(
                        session,
                        date_from=current_day.strftime("%Y-%m-%d"),
                        date_to=current_day.strftime("%Y-%m-%d"),
                        id_name=id_name,
                        url=base_url,
                        limit=limit,
                        offset=offset,
                        timeout=timeout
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

            except Exception as error:
                try:
                    status = "failed"
                    finished_at = datetime.now(timezone.utc)
                    save_manifest(run_id, source, current_day, status, files_count,
                            records_count, started_at, finished_at, bucket, error_message=str(error))
                except Exception as manifest_error:
                    print(f"Cannot save manifest: {manifest_error}")

                raise

            else:
                status = "success"
                finished_at = datetime.now(timezone.utc)
            
                save_manifest(run_id, source, current_day, status, files_count,
                            records_count, started_at, finished_at, bucket)
            current_day = current_day + timedelta(days=1)
        

