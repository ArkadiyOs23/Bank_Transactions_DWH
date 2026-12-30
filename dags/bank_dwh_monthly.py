"""Loads one month of transactions: file -> PostgreSQL -> ClickHouse -> marts."""
from datetime import datetime, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

from etl import steps


def current_month():
    return get_current_context()["data_interval_start"].date()


@dag(
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2025, 12, 1),
    catchup=True,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["bank_dwh"],
)
def bank_dwh_monthly():
    @task
    def extract_to_staging():
        return steps.extract(current_month())

    @task
    def transform_to_postgres():
        return steps.transform(current_month())

    @task
    def load_dimensions():
        steps.load_dimensions()

    @task
    def load_facts():
        return steps.load_facts(current_month())

    @task
    def build_marts():
        steps.build_marts(current_month())

    @task
    def reconcile(counts):
        return steps.reconcile(current_month(), counts)

    counts = transform_to_postgres()
    extract_to_staging() >> counts >> [load_dimensions(), load_facts()] >> build_marts() >> reconcile(counts)


bank_dwh_monthly()
