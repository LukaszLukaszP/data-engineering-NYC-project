import json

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