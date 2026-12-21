"""Sensors.

journal_pdf_sensor       The "listener": starts journal_processing_job for a date as soon as a
                         finished {JournalNo}.pdf (never a .pdf.tmp) is in that date's
                         JournalDownloader/output. Fires once per file (run_key).

Global exception handler / report e-mail (to consult.ai@vikramgarg.in):
pipeline_failure_email   any run in this code location fails: records step errors that happened
                         outside a component in its status file, then e-mails the report of every
                         component (failures, partial failures, successes) with the run errors.
pipeline_success_email   a processing run succeeds: e-mails the same report (it still lists
                         PARTIAL_SUCCESS components and their failed items).
                         A download run that found no journal (SKIPPED) is reported as well.
"""
from __future__ import annotations

import json
from datetime import timedelta

from dagster import (
    DagsterEventType,
    DagsterRunStatus,
    DefaultSensorStatus,
    RunFailureSensorContext,
    RunRequest,
    RunStatusSensorContext,
    RunsFilter,
    SensorEvaluationContext,
    SkipReason,
    run_failure_sensor,
    run_status_sensor,
    sensor,
)

from .core.config import COMPONENTS, local_path, parse_run_date, run_context, settings, today_ist
from .core.notifier import report_and_notify
from .core.tracking import record_crash
from .jobs import DOWNLOAD_JOB_NAME, journal_processing_job
from .schedules import IN_PROGRESS

_cfg = settings().get("sensors", {})
_status = DefaultSensorStatus.RUNNING if _cfg.get("enabled", True) else DefaultSensorStatus.STOPPED
POLL = int(_cfg.get("poll_seconds", 60))
LOOKBACK = int(_cfg.get("lookback_days", 7))


def _email_enabled() -> bool:
    return bool(settings().get("email", {}).get("enabled", True))


# ------------------------------------------------------------------ listener
@sensor(name="journal_pdf_sensor", job=journal_processing_job, minimum_interval_seconds=POLL,
        default_status=_status,
        description="Starts the processing job when {JournalNo}.pdf appears in JournalDownloader/output.")
def journal_pdf_sensor(context: SensorEvaluationContext):
    root = local_path(settings()["paths"]["processing_root"])
    today = today_ist()
    found = False
    for back in range(LOOKBACK):
        day = today - timedelta(days=back)
        out = root / day.strftime("%d-%m-%Y") / "JournalDownloader" / "output"
        if not out.is_dir():
            continue
        for pdf in sorted(p for p in out.glob("*.pdf") if p.is_file()):
            found = True
            partition = day.isoformat()
            busy = context.instance.get_runs(
                filters=RunsFilter(statuses=IN_PROGRESS, tags={"dagster/partition": partition}), limit=1)
            if busy:   # e.g. the download run still finishing, or a manual "materialize all"
                context.log.info("%s: waiting, run %s for %s is in progress", pdf.name, busy[0].run_id, partition)
                continue
            yield RunRequest(run_key=f"{partition}:{pdf.name}", partition_key=partition,
                             tags={"journal/trigger": "journal_pdf_sensor", "journal/pdf": pdf.name})
    if not found:
        yield SkipReason(f"no journal PDF in the last {LOOKBACK} day(s) of {root}")


# ----------------------------------------------------- global exception handler
def _partition(run) -> str | None:
    return run.tags.get("dagster/partition")


def _step_errors(context: RunFailureSensorContext, run_date) -> list[str]:
    errors = []
    ctx = run_context(run_date)
    for event in context.get_step_failure_events():
        step = event.step_key or "?"
        data = event.event_specific_data
        err = getattr(data, "error", None)
        text = err.to_string() if err is not None else (event.message or "step failed")
        errors.append(f"step {step} failed:\n{text}")
        if step in COMPONENTS:
            # A crash before or outside the component's own tracking leaves no FAILED status file.
            f = ctx.status_dir / f"{step}.json"
            current = json.loads(f.read_text(encoding="utf-8")).get("status") if f.exists() else None
            if current != "FAILED":
                record_crash(step, ctx, text)
    return errors


@run_failure_sensor(name="pipeline_failure_email", default_status=DefaultSensorStatus.RUNNING,
                    minimum_interval_seconds=30,
                    description="Global exception handler: e-mails the run report when any run fails.")
def pipeline_failure_email(context: RunFailureSensorContext):
    run = context.dagster_run
    partition = _partition(run)
    if not partition:
        context.log.warning("run %s has no partition; no report", run.run_id)
        return
    run_date = parse_run_date(partition)
    errors = [f"run {run.run_id} ({run.job_name}) failed: {context.failure_event.message}"]
    try:
        errors += _step_errors(context, run_date)
    except Exception as exc:   # never lose the e-mail because the event log could not be read
        errors.append(f"(could not read step failures: {exc})")
    try:
        result = report_and_notify(run_date, run_errors=errors, send=_email_enabled())
        context.log.info("failure report for %s sent: %s", partition, result["subject"])
    except Exception as exc:
        context.log.error("could not send the failure report for %s: %s (saved in _status/report.html)",
                          partition, exc)


@run_status_sensor(name="pipeline_success_email", run_status=DagsterRunStatus.SUCCESS,
                   default_status=DefaultSensorStatus.RUNNING, minimum_interval_seconds=30,
                   description="E-mails the run report when a processing run finishes, and when the "
                               "download run found no journal for the date.")
def pipeline_success_email(context: RunStatusSensorContext):
    run = context.dagster_run
    partition = _partition(run)
    if not partition:
        return
    run_date = parse_run_date(partition)
    if run.job_name == DOWNLOAD_JOB_NAME:
        f = run_context(run_date).status_dir / "JournalDownloader.json"
        status = json.loads(f.read_text(encoding="utf-8")).get("status") if f.exists() else None
        if status != "SKIPPED":
            return       # journal downloaded: the processing run sends the report when it ends
    else:
        # any run that executed processing steps (the processing job, or a manual materialization)
        steps = {e.step_key for e in context.instance.all_logs(run.run_id, of_type=DagsterEventType.STEP_SUCCESS)}
        if not steps & set(COMPONENTS[1:]):
            return
    try:
        result = report_and_notify(run_date, send=_email_enabled())
        context.log.info("report for %s sent: %s", partition, result["subject"])
    except Exception as exc:
        context.log.error("could not send the report for %s: %s (saved in _status/report.html)", partition, exc)


SENSORS = [journal_pdf_sensor, pipeline_failure_email, pipeline_success_email]
