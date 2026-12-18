import argparse
from ingestion.ingest_data import run_ingestion
import logging

def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )
    parser = argparse.ArgumentParser(
        description="NYC Road Safety Data Ingestion"
        
    )

    parser.add_argument("--date-from", required=True, type=str)
    parser.add_argument("--date-to", required=True, type=str)
    parser.add_argument("--sources", required=True, nargs="+", type=str)

    args = parser.parse_args()

    run_ingestion(
        date_from=args.date_from,
        date_to=args.date_to,
        sources=args.sources
    )


if __name__ == "__main__":
    main()