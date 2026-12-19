import argparse
from ingestion.ingest_data import run_ingestion
import logging
from dotenv import load_dotenv

def main():
    load_dotenv()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )
    parser = argparse.ArgumentParser(
        description="NYC Road Safety Data Ingestion"
        
    )

    parser.add_argument("--mode", choices=["manual", "incremental"], default="manual")
    parser.add_argument("--date-from", type=str)
    parser.add_argument("--date-to", type=str)
    parser.add_argument("--sources", required=True, nargs="+", type=str)

    args = parser.parse_args()

    run_ingestion(
        date_from=args.date_from,
        date_to=args.date_to,
        sources=args.sources,
        mode=args.mode
    )


if __name__ == "__main__":
    main()