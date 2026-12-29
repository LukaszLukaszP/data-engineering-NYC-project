import json
from datetime import date

def load_manifest(source, bucket, current_day, run_id, stage):
    path = (
            f"metadata/{stage}/{source}/"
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

def save_manifest(
    source, bucket, current_day, run_id, stage,
    status, started_at, finished_at=None,
    error_message=None, **details
):
    manifest = {
        **details,
        "run_id": str(run_id),
        "source": source,
        "date": current_day.isoformat(),
        "status": status,
        "started_at": started_at.isoformat(),
        "finished_at": (
            finished_at.isoformat()
            if finished_at is not None else None
        ),
        "error_message": error_message
    }

    path = (
        f"metadata/{stage}/{source}/"
        f"year={current_day.year}/"
        f"month={current_day.month:02d}/"
        f"day={current_day.day:02d}/"
        f"run_id={run_id}/"
        "manifest.json"
    )

    blob = bucket.blob(path)

    blob.upload_from_string(
        json.dumps(manifest),
        content_type="application/json"
    )

def is_stage_successful(bucket, batch, stage):
    manifest = load_manifest(batch["source"], bucket, date.fromisoformat(batch["date"]), batch["run_id"], stage)

    if manifest is None:
        return False
    
    return manifest["status"] == "success"

def discover_pending_batches(bucket, sources):
    pending_batches = []

    for source in sources:
        blobs = bucket.list_blobs(
            prefix=f"metadata/ingestion/{source}/"
        )

        for blob in blobs:
            if not blob.name.endswith("/manifest.json"):
                continue

            manifest = json.loads(blob.download_as_text())

            if manifest["status"] != "success":
                continue

            batch = {
                "source": source,
                "date": manifest["date"],
                "run_id": manifest["run_id"]
            }

            if not is_stage_successful(bucket, batch, "loading"):
                pending_batches.append(batch)

    return sorted(
        pending_batches,
        key=lambda batch: (
            batch["date"],
            batch["source"],
            batch["run_id"]
        )
    )

def is_backfill_batch_completed(bucket, source, batch_start, batch_end):
    prefix = (
        f"metadata/ingestion/{source}/"
        f"year={batch_start.year}/"
        f"month={batch_start.month:02d}/"
        f"day={batch_start.day:02d}/"
    )

    for blob in bucket.list_blobs(prefix=prefix):
        if not blob.name.endswith("/manifest.json"):
            continue

        manifest = json.loads(blob.download_as_text())

        if (
            manifest.get("status") == "success"
            and manifest.get("mode") == "backfill"
            and manifest.get("date_from") == batch_start.isoformat()
            and manifest.get("date_to") == batch_end.isoformat()
        ):
            return True

    return False