"""Schedules for JournalDownloader, driven by config/pipeline_config.yaml.

friday_journal_schedule     schedule.cron          (default 5:00 pm every Friday, IST)
saturday_fallback_schedule  schedule.fallback_cron (default 12:00 noon Saturday, IST)

The fallback downloads Friday's journal (partition = Friday's date) unless Friday's
JournalDownloader already SUCCEEDED, or a download run for Friday is still in progress.
So it covers: Dagster not running on Friday at 5 pm, Friday's run failing, and the journal
not yet being on the site at 5 pm.
"""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta

from dagster import (
    DagsterRunStatus,
    DefaultScheduleStatus,
    RunRequest,
    RunsFilter,
    ScheduleEvaluationContext,
    SkipReason,
    schedule,
)

from .core.config import run_context, settings, tz
from .jobs import DOWNLOAD_JOB_NAME, journal_download_job

_cfg = settings()["schedule"]
_status = DefaultScheduleStatus.RUNNING if _cfg.get("enabled", True) else DefaultScheduleStatus.STOPPED
TIMEZONE = settings().get("timezone", "Asia/Kolkata")

IN_PROGRESS = [DagsterRunStatus.QUEUED, DagsterRunStatus.NOT_STARTED, DagsterRunStatus.STARTING,
               DagsterRunStatus.STARTED]


def _local_date(context: ScheduleEvaluationContext) -> date:
    when = context.scheduled_execution_time or datetime.now(tz())
    return when.astimezone(tz()).date()


def previous_friday(day: date) -> date:
    """The Friday on or before `day` (Friday = weekday 4)."""
    return day - timedelta(days=(day.weekday() - 4) % 7)


def downloader_status(day: date) -> str | None:
    f = run_context(day).status_dir / "JournalDownloader.json"
    if not f.exists():
        return None
    return json.loads(f.read_text(encoding="utf-8")).get("status")


@schedule(name="friday_journal_schedule", cron_schedule=_cfg["cron"], job=journal_download_job,
          execution_timezone=TIMEZONE, default_status=_status,
          description="JournalDownloader at the configured Friday time (IST).")
def friday_journal_schedule(context: ScheduleEvaluationContext):
    day = _local_date(context)
    return RunRequest(run_key=f"scheduled-{day.isoformat()}", partition_key=day.isoformat(),
                      tags={"journal/trigger": "friday_schedule"})


@schedule(name="saturday_fallback_schedule", cron_schedule=_cfg["fallback_cron"], job=journal_download_job,
          execution_timezone=TIMEZONE, default_status=_status,
          description="If Friday's journal was not downloaded, download it on Saturday at noon (IST).")
def saturday_fallback_schedule(context: ScheduleEvaluationContext):
    friday = previous_friday(_local_date(context))
    status = downloader_status(friday)
    if status == "SUCCEEDED":
        return SkipReason(f"JournalDownloader already succeeded for {friday:%d/%m/%Y}")
    running = context.instance.get_runs(
        filters=RunsFilter(job_name=DOWNLOAD_JOB_NAME, statuses=IN_PROGRESS,
                           tags={"dagster/partition": friday.isoformat()}), limit=1)
    if running:
        return SkipReason(f"a download run for {friday:%d/%m/%Y} is still in progress")
    context.log.info("Friday %s: JournalDownloader status %s, running the fallback", friday, status or "NOT RUN")
    return RunRequest(run_key=f"fallback-{friday.isoformat()}", partition_key=friday.isoformat(),
                      tags={"journal/trigger": "saturday_fallback"})


SCHEDULES = [friday_journal_schedule, saturday_fallback_schedule]
