"""Jobs.

journal_download_job    JournalDownloader only; started by the Friday / Saturday schedules.
journal_processing_job  every other component; started by journal_pdf_sensor as soon as
                        {JournalNo}.pdf appears in JournalDownloader/output.
"""
from __future__ import annotations

from dagster import AssetSelection, define_asset_job

from .assets import DOWNLOAD_ASSETS, PARTITIONS, PROCESSING_ASSETS

DOWNLOAD_JOB_NAME = "journal_download_job"
PROCESSING_JOB_NAME = "journal_processing_job"

journal_download_job = define_asset_job(
    DOWNLOAD_JOB_NAME,
    selection=AssetSelection.assets(*DOWNLOAD_ASSETS),
    partitions_def=PARTITIONS,
    description="1. JournalDownloader: downloads the week's Designs journal PDF.",
    tags={"journal/job": "download"},
)

journal_processing_job = define_asset_job(
    PROCESSING_JOB_NAME,
    selection=AssetSelection.assets(*PROCESSING_ASSETS),
    partitions_def=PARTITIONS,
    description="2-7: renewals SQL, design details, design PDFs, view images, ingestion, "
                "secondary-images SQL. Steps 2, 3 and 4 run in parallel.",
    tags={"journal/job": "processing"},
)
