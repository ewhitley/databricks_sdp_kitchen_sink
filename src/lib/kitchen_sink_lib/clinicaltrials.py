"""A PySpark custom data source for the public ClinicalTrials.gov v2 API.

Usage (inside a pipeline or notebook):

    from kitchen_sink_lib.clinicaltrials import ClinicalTrialsDataSource
    spark.dataSource.register(ClinicalTrialsDataSource)
    df = (spark.read.format("clinicaltrials")
            .option("conditions", "type2_diabetes=type 2 diabetes|copd=COPD")
            .option("max_studies_per_condition", "25")
            .load())

Why a data source instead of `requests` in a loop? It turns an API into a first-class Spark
format: partitions run in parallel (one per condition), the schema is declared once, and the same
reader works in SQL-centric teams via `spark.read.format(...)`. API docs: https://clinicaltrials.gov/data-api/api
"""

from __future__ import annotations

import time
from typing import Iterator

from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

from .ctgov import API_URL, SCHEMA, parse_conditions_option, study_to_row


class _ConditionPartition(InputPartition):
    def __init__(self, cohort: str, term: str):
        self.cohort = cohort
        self.term = term


class ClinicalTrialsReader(DataSourceReader):
    def __init__(self, options: dict[str, str]):
        self.pairs = parse_conditions_option(options.get("conditions", ""))
        self.max_studies = int(options.get("max_studies_per_condition", "25"))
        self.status = options.get("status", "RECRUITING")
        self.country = options.get("country", "United States")
        self.timeout = int(options.get("timeout_seconds", "30"))

    def partitions(self):
        return [_ConditionPartition(c, t) for c, t in self.pairs]

    def read(self, partition: _ConditionPartition) -> Iterator[tuple]:
        import requests  # imported on the executor

        fetched, token = 0, None
        while fetched < self.max_studies:
            params = {
                "query.cond": partition.term,
                "query.locn": self.country,
                "filter.overallStatus": self.status,
                "pageSize": min(100, self.max_studies - fetched),
                "format": "json",
            }
            if token:
                params["pageToken"] = token
            resp = None
            for attempt in range(4):  # polite retry with backoff on 429/5xx
                resp = requests.get(API_URL, params=params, timeout=self.timeout)
                if resp.status_code < 429:
                    break
                time.sleep(2**attempt)
            resp.raise_for_status()
            body = resp.json()
            for study in body.get("studies", []):
                yield study_to_row(partition.cohort, partition.term, study)
                fetched += 1
                if fetched >= self.max_studies:
                    break
            token = body.get("nextPageToken")
            if not token:
                break


class ClinicalTrialsDataSource(DataSource):
    """spark.read.format("clinicaltrials")"""

    @classmethod
    def name(cls) -> str:
        return "clinicaltrials"

    def schema(self) -> str:
        return SCHEMA

    def reader(self, schema) -> DataSourceReader:
        return ClinicalTrialsReader(self.options)
