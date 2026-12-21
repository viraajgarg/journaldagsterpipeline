"""Per-component run tracking: logging, job API calls and a status file for the e-mail report.

Usage inside a component:

    with ComponentRun("JournalRenewalsExtractor", ctx) as run:
        run.ok("388262-001")                    # one item succeeded
        run.fail("388263-001", "HTTP 500")      # one item failed, processing continues
        run.metric("sql_rows", 42)

Status rules: an exception escaping the block -> FAILED; some items failed -> PARTIAL_SUCCESS;
everything succeeded -> SUCCEEDED. The same status is sent to PUT /job/journal and written to
{processing}/{date}/_status/{component}.json, which the global exception handler e-mails.
"""
from __future__ import annotations

import json
import logging
import sys
import traceback
from datetime import datetime

from .api_client import DesignApi
from .config import RunContext, log_dir, tz

STATUS_SUCCEEDED = "SUCCEEDED"
STATUS_PARTIAL = "PARTIAL_SUCCESS"
STATUS_FAILED = "FAILED"
STATUS_SKIPPED = "SKIPPED"     # nothing to do (e.g. no journal published today); not sent to the job API


class NothingToProcess(Exception):
    """Raised when a component finds no input for this run (reported as SKIPPED)."""


def component_logger(component: str, ctx: RunContext) -> logging.Logger:
    logger = logging.getLogger(f"journal_dagster.{component}")
    logger.setLevel(logging.INFO)
    folder = log_dir() / ctx.folder_name
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{component}.log"
    if not any(getattr(h, "baseFilename", None) == str(path) for h in logger.handlers):
        fh = logging.FileHandler(path, encoding="utf-8")
        fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(name)s %(message)s"))
        logger.addHandler(fh)
    if not any(isinstance(h, logging.StreamHandler) and not hasattr(h, "baseFilename") for h in logger.handlers):
        sh = logging.StreamHandler(sys.stdout)
        sh.setFormatter(logging.Formatter("%(levelname)-7s %(message)s"))
        logger.addHandler(sh)
    return logger


class ComponentRun:
    def __init__(self, component: str, ctx: RunContext, journal_no: str | None = None,
                 api: DesignApi | None = None, register_job: bool = True):
        self.component = component
        self.ctx = ctx
        self.journal_no = journal_no
        self.api = api or DesignApi()
        self.register_job = register_job
        self.log = component_logger(component, ctx)
        self.succeeded: list[str] = []
        self.failures: list[dict] = []
        self.warnings: list[str] = []
        self.metrics: dict = {}
        self.job_id: int | None = None
        self.started = datetime.now(tz())
        self.status = "RUNNING"
        self.error: str | None = None

    # ----------------------------------------------------------- recording
    def ok(self, item: str) -> None:
        self.succeeded.append(item)

    def fail(self, item: str, reason: str) -> None:
        self.failures.append({"item": item, "reason": str(reason)[:1000]})
        self.log.error("%s: %s", item, reason)

    def warn(self, message: str) -> None:
        self.warnings.append(message)
        self.log.warning(message)

    def metric(self, key: str, value) -> None:
        self.metrics[key] = value

    # ------------------------------------------------------------- job API
    def start_job(self, journal_no: str | None = None) -> None:
        """POST /job/journal with job_status STARTED. Safe to call once journal_no is known."""
        if journal_no:
            self.journal_no = journal_no
        if not self.register_job or self.job_id or not self.journal_no:
            return
        try:
            self.job_id = self.api.create_job(self.component, self.journal_no, self.ctx.run_date)
            self.log.info("job %s created (STARTED) for journal %s", self.job_id, self.journal_no)
        except Exception as exc:  # the job API must never stop the pipeline
            self.warn(f"could not create job record: {exc}")

    def _finish_job(self) -> None:
        if not self.job_id or self.status == STATUS_SKIPPED:
            return
        try:
            self.api.update_job(self.job_id, self.status)
            self.log.info("job %s updated to %s", self.job_id, self.status)
        except Exception as exc:
            self.warn(f"could not update job record {self.job_id}: {exc}")

    # ------------------------------------------------------------- context
    def __enter__(self) -> "ComponentRun":
        self.log.info("=== %s started for %s ===", self.component, self.ctx.folder_name)
        self.start_job()
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc_type is NothingToProcess:
            self.status = STATUS_SKIPPED
            self.error = str(exc)
            self.log.warning("skipped: %s", exc)
        elif exc_type is not None:
            self.status = STATUS_FAILED
            self.error = "".join(traceback.format_exception(exc_type, exc, tb))[-4000:]
            self.log.error("component failed: %s", exc, exc_info=(exc_type, exc, tb))
        elif self.failures and self.succeeded:
            self.status = STATUS_PARTIAL
        elif self.failures:
            self.status = STATUS_FAILED
        else:
            self.status = STATUS_SUCCEEDED
        self._finish_job()
        self.write_status()
        self.log.info("=== %s finished: %s (%d ok, %d failed) ===", self.component, self.status,
                      len(self.succeeded), len(self.failures))
        # NothingToProcess is swallowed (a skipped run is not an error); other exceptions propagate
        return exc_type is NothingToProcess

    def summary(self) -> dict:
        return {
            "component": self.component,
            "run_date": self.ctx.folder_name,
            "journal_no": self.journal_no,
            "status": self.status,
            "job_id": self.job_id,
            "started": self.started.isoformat(timespec="seconds"),
            "finished": datetime.now(tz()).isoformat(timespec="seconds"),
            "succeeded_count": len(self.succeeded),
            "failed_count": len(self.failures),
            "failures": self.failures[:200],
            "warnings": self.warnings[:100],
            "metrics": self.metrics,
            "error": self.error,
        }

    def write_status(self) -> None:
        path = self.ctx.status_dir / f"{self.component}.json"
        if self.status == STATUS_SKIPPED and path.exists():
            # A rerun that found nothing left to do keeps the earlier run's result in the report.
            earlier = json.loads(path.read_text(encoding="utf-8"))
            if earlier.get("status") not in (STATUS_SKIPPED, None):
                earlier.setdefault("warnings", []).append(
                    f"rerun at {datetime.now(tz()):%d/%m/%Y %H:%M}: nothing left to do ({self.error})")
                path.write_text(json.dumps(earlier, indent=2, default=str), encoding="utf-8")
                return
        path.write_text(json.dumps(self.summary(), indent=2, default=str), encoding="utf-8")


def record_crash(component: str, ctx: RunContext, error: str) -> None:
    """Used by the Dagster failure sensor when a step dies outside ComponentRun."""
    path = ctx.status_dir / f"{component}.json"
    data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {
        "component": component, "run_date": ctx.folder_name, "succeeded_count": 0,
        "failed_count": 0, "failures": [], "warnings": [], "metrics": {}}
    data["status"] = STATUS_FAILED
    data["error"] = (data.get("error") or "") + "\n" + error[-4000:]
    path.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
