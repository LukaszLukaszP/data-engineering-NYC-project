from airflow.sdk import dag, task
import pendulum


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 29, tz="UTC"),
    catchup=False
)
def first_pipeline():

    @task
    def extract():
        return [10, 20, 30, 40, 50]

    @task
    def transform(data):
        return sum(data)

    @task
    def load(data):
        print(data)

    extracted_data = extract()
    transformed_data = transform(extracted_data)
    load(transformed_data)

first_pipeline()