import json
import os
from calendar import monthrange
from collections import Counter
from datetime import date

from dotenv import load_dotenv
from google.cloud import storage

from common.manifests import load_manifest


SOURCES = ["crashes", "vehicles", "person"]
DATE_FROM = date(2022, 1, 1)
DATE_TO = date(2026, 12, 28)


def validate_manifests():
    load_dotenv()

    client = storage.Client(
        project=os.environ["GCP_PROJECT_ID"]
    )
    bucket = client.bucket(
        os.environ["GCS_BUCKET_NAME"]
    )

    issues = []

    for source in SOURCES:
        totals = Counter()
        completed_ranges = Counter()

        expected_ranges = {
            (
                date(year, month, 1).isoformat(),
                min(
                    date(year, month, monthrange(year, month)[1]),
                    DATE_TO
                ).isoformat()
            )
            for year in range(DATE_FROM.year, DATE_TO.year + 1)
            for month in range(1, 13)
            if DATE_FROM <= date(year, month, 1) <= DATE_TO
        }

        blobs = bucket.list_blobs(
            prefix=f"metadata/ingestion/{source}/"
        )

        for blob in blobs:
            if not blob.name.endswith("/manifest.json"):
                continue

            ingestion = json.loads(blob.download_as_text())

            if ingestion.get("mode") != "backfill":
                continue

            if ingestion.get("status") != "success":
                continue

            batch_range = (
                ingestion["date_from"],
                ingestion["date_to"]
            )

            if batch_range not in expected_ranges:
                continue

            current_day = date.fromisoformat(ingestion["date"])
            run_id = ingestion["run_id"]

            batch_label = f"{source} | {current_day} | {run_id}"

            completed_ranges[batch_range] += 1
            totals["ingestion_success"] += 1
            totals["records_count"] += ingestion["records_count"]
            totals["files_count"] += ingestion["files_count"]

            processing = load_manifest(
                source, bucket, current_day, run_id, "processing"
            )

            loading = load_manifest(
                source, bucket, current_day, run_id, "loading"
            )

            if processing and processing["status"] == "success":
                totals["processing_success"] += 1
            else:
                issues.append(
                    f"{batch_label}: processing not successful"
                )

            if loading and loading["status"] == "success":
                totals["loading_success"] += 1

                staging_rows = loading.get("staging_rows")
                affected_rows = loading.get("affected_rows")

                if staging_rows is None or affected_rows is None:
                    issues.append(
                        f"{batch_label}: missing loading metrics"
                    )
                    continue

                totals["staging_rows"] += staging_rows
                totals["affected_rows"] += affected_rows

                difference = (
                    ingestion["records_count"] - staging_rows
                )

                totals["bronze_staging_difference"] += difference

                if difference != 0:
                    issues.append(
                        f"{batch_label}: "
                        f"Bronze - staging = {difference}"
                    )

                if affected_rows > staging_rows:
                    issues.append(
                        f"{batch_label}: affected rows exceed staging"
                    )

            else:
                issues.append(
                    f"{batch_label}: loading not successful"
                )

        missing_ranges = expected_ranges - set(completed_ranges)

        for batch_range in sorted(missing_ranges):
            issues.append(
                f"{source}: missing batch {batch_range}"
            )

        for batch_range, count in completed_ranges.items():
            if count > 1:
                issues.append(
                    f"{source}: repeated batch {batch_range}, count={count}"
                )

        print(f"\n{'=' * 50}")
        print(f"SOURCE: {source}")
        print(f"{'=' * 50}")
        print(f"Expected batches:      {len(expected_ranges)}")
        print(f"Covered batches:       {len(completed_ranges)}")
        print(f"Ingestion success:     {totals['ingestion_success']}")
        print(f"Processing success:    {totals['processing_success']}")
        print(f"Loading success:       {totals['loading_success']}")
        print(f"Bronze files:          {totals['files_count']}")
        print(f"Bronze records:        {totals['records_count']}")
        print(f"Staging rows:          {totals['staging_rows']}")
        print(f"MERGE affected rows:   {totals['affected_rows']}")
        print(f"Bronze - staging:      {totals['bronze_staging_difference']}")

    print(f"\n{'=' * 50}")
    print(f"ISSUES FOUND: {len(issues)}")
    print(f"{'=' * 50}")

    for issue in issues:
        print(issue)


if __name__ == "__main__":
    validate_manifests()