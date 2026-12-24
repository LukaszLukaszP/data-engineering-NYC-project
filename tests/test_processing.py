import pytest
from datetime import date
from pyspark.sql import SparkSession

from processing.schemas import (
    CRASHES_BRONZE_SCHEMA,
    VEHICLES_BRONZE_SCHEMA,
    PERSON_BRONZE_SCHEMA
)

from processing.process_data import (
    transform_crashes,
    transform_vehicles,
    transform_person
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("Processing tests")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    try:
        yield session
    finally:
        session.stop()


BASE_RECORD = {
    ":updated_at": "2026-12-16T10:00:00.000Z",
    "crash_date": "2026-12-16",
    "crash_time": "12:30"
}


def test_crashes_cleaning_and_deduplication(spark):
    records = [
        {
            **BASE_RECORD,
            "collision_id": "c1",
            ":updated_at": "2026-12-16T09:00:00.000Z",
            "borough": "OLD"
        },
        {
            **BASE_RECORD,
            "collision_id": "c1",
            "borough": "NEW",
            "number_of_persons_injured": "-2",
            "number_of_persons_killed": "unknown",
            "latitude": "91",
            "longitude": "-181"
        }
    ]

    df = spark.createDataFrame(records, CRASHES_BRONZE_SCHEMA)

    silver, rejected = transform_crashes(df)

    rows = silver.collect()

    assert len(rows) == 1
    assert rows[0].borough == "NEW"
    assert rows[0].crash_date == date(2026, 12, 16)
    assert rows[0].number_of_persons_injured is None
    assert rows[0].number_of_persons_killed is None
    assert rows[0].latitude is None
    assert rows[0].longitude is None
    assert rejected.count() == 0


def test_invalid_records_are_rejected(spark):
    records = [
        {**BASE_RECORD, "collision_id": "valid"},
        {**BASE_RECORD, "collision_id": None},
        {**BASE_RECORD, "collision_id": ""},
        {**BASE_RECORD, "collision_id": "   "},
        {
            **BASE_RECORD,
            "collision_id": "invalid_timestamp",
            ":updated_at": "not-a-date"
        }
    ]

    df = spark.createDataFrame(records, CRASHES_BRONZE_SCHEMA)

    silver, rejected = transform_crashes(df)

    assert silver.count() == 1
    assert rejected.count() == 4


def test_vehicles_cleaning(spark):
    records = [
        {
            **BASE_RECORD,
            "unique_id": "v1",
            "vehicle_year": "1880",
            "vehicle_occupants": "0"
        },
        {
            **BASE_RECORD,
            "unique_id": "v2",
            "vehicle_year": "2028",
            "vehicle_occupants": "-1"
        },
        {
            **BASE_RECORD,
            "unique_id": "v3",
            "vehicle_year": "1879"
        },
        {
            **BASE_RECORD,
            "unique_id": "v4",
            "crash_date": None,
            "vehicle_year": "2020"
        },
        {
            **BASE_RECORD,
            "unique_id": "v5",
            "vehicle_year": "2027"
        }
    ]

    df = spark.createDataFrame(records, VEHICLES_BRONZE_SCHEMA)

    silver, rejected = transform_vehicles(df)

    rows = {
        row.unique_id: row
        for row in silver.collect()
    }

    assert len(rows) == 5

    assert rows["v1"].vehicle_year == 1880
    assert rows["v1"].vehicle_occupants == 0

    assert rows["v2"].vehicle_year is None
    assert rows["v2"].vehicle_occupants is None

    assert rows["v3"].vehicle_year is None
    assert rows["v4"].vehicle_year == 2020
    assert rows["v5"].vehicle_year == 2027

    assert rejected.count() == 0


def test_person_cleaning(spark):
    records = [
        {
            **BASE_RECORD,
            "unique_id": "p1",
            "person_age": "0",
            "vehicle_id": None
        },
        {
            **BASE_RECORD,
            "unique_id": "p2",
            "person_age": "125"
        },
        {
            **BASE_RECORD,
            "unique_id": "p3",
            "person_age": "126"
        },
        {
            **BASE_RECORD,
            "unique_id": "p4",
            "person_age": "-1"
        }
    ]

    df = spark.createDataFrame(records, PERSON_BRONZE_SCHEMA)

    silver, rejected = transform_person(df)

    rows = {
        row.unique_id: row
        for row in silver.collect()
    }

    assert len(rows) == 4
    assert rows["p1"].person_age == 0
    assert rows["p1"].vehicle_id is None
    assert rows["p2"].person_age == 125
    assert rows["p3"].person_age is None
    assert rows["p4"].person_age is None
    assert rejected.count() == 0


@pytest.mark.parametrize(
    "schema,transform",
    [
        (CRASHES_BRONZE_SCHEMA, transform_crashes),
        (VEHICLES_BRONZE_SCHEMA, transform_vehicles),
        (PERSON_BRONZE_SCHEMA, transform_person)
    ],
    ids=["crashes", "vehicles", "person"]
)
def test_empty_batch(spark, schema, transform):
    df = spark.createDataFrame([], schema)

    silver, rejected = transform(df)

    assert silver.count() == 0
    assert rejected.count() == 0