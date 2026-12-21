"""Dagster entry point:  dagster dev -m journal_dagster.definitions   (see scripts/start_dagster.ps1)."""
from __future__ import annotations

from dagster import Definitions, multiprocess_executor

from .assets import ALL_ASSETS
from .jobs import journal_download_job, journal_processing_job
from .schedules import SCHEDULES
from .sensors import SENSORS

defs = Definitions(
    assets=ALL_ASSETS,
    jobs=[journal_download_job, journal_processing_job],
    schedules=SCHEDULES,
    sensors=SENSORS,
    # Steps run in separate processes, so the three parallel components really run at once.
    executor=multiprocess_executor.configured({"max_concurrent": 4}),
)
