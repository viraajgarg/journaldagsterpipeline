"""Dagster layer: definitions, schedules, the journal-PDF sensor, a full in-process run with
mocked sites / API / database, and the failure e-mail sensor.

    .venv\\Scripts\\python -m pytest -q
"""
from __future__ import annotations

import csv
import json
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
from dagster import (
    DagsterEventType,
    RunRequest,
    SkipReason,
    build_run_status_sensor_context,
    build_schedule_context,
    build_sensor_context,
    instance_for_test,
    materialize,
)

from test_pipeline import (  # noqa: F401  (fixtures are used by name)
    DETAILS_HTML, GALLERY_HTML, JOURNAL_HTML, PNG, Resp, config, fake_api, make_journal_pdf,
)

IST = ZoneInfo("Asia/Kolkata")


@pytest.fixture
def instance():
    with instance_for_test() as inst:   # sqlite in a temp folder
        yield inst


def test_definitions_load():
    from journal_dagster.definitions import defs
    repo = defs.get_repository_def()
    assert {j.name for j in repo.get_all_jobs()} >= {"journal_download_job", "journal_processing_job"}
    assert {s.name for s in repo.schedule_defs} == {"friday_journal_schedule", "saturday_fallback_schedule"}
    assert {s.name for s in repo.sensor_defs} == {"journal_pdf_sensor", "pipeline_failure_email",
                                                  "pipeline_success_email"}
    from journal_dagster.schedules import friday_journal_schedule, saturday_fallback_schedule
    assert friday_journal_schedule.cron_schedule == "0 17 * * 5"
    assert saturday_fallback_schedule.cron_schedule == "0 12 * * 6"
    assert friday_journal_schedule.execution_timezone == "Asia/Kolkata"


def test_friday_schedule(instance):
    from journal_dagster.schedules import friday_journal_schedule
    ctx = build_schedule_context(instance=instance, scheduled_execution_time=datetime(2026, 12, 11, 17, 0, tzinfo=IST))
    req = friday_journal_schedule(ctx)
    assert isinstance(req, RunRequest) and req.partition_key == "2026-12-11"


def test_saturday_fallback(instance):
    from journal_dagster.core.config import run_context
    from journal_dagster.schedules import previous_friday, saturday_fallback_schedule
    sat = datetime(2026, 12, 12, 12, 0, tzinfo=IST)
    assert str(previous_friday(sat.date())) == "2026-12-11"

    # Friday never ran -> fallback downloads Friday's journal
    req = saturday_fallback_schedule(build_schedule_context(instance=instance, scheduled_execution_time=sat))
    assert isinstance(req, RunRequest) and req.partition_key == "2026-12-11"

    # Friday ran but no journal yet (SKIPPED) -> fallback still runs
    status = run_context("11/12/2026").status_dir / "JournalDownloader.json"
    status.write_text(json.dumps({"status": "SKIPPED"}), encoding="utf-8")
    assert isinstance(saturday_fallback_schedule(build_schedule_context(instance=instance,
                                                                        scheduled_execution_time=sat)), RunRequest)

    # Friday succeeded -> skipped
    status.write_text(json.dumps({"status": "SUCCEEDED"}), encoding="utf-8")
    res = saturday_fallback_schedule(build_schedule_context(instance=instance, scheduled_execution_time=sat))
    assert isinstance(res, SkipReason)


def test_journal_pdf_sensor(instance, config):
    from journal_dagster.core.config import today_ist
    from journal_dagster.sensors import journal_pdf_sensor
    out = config / "processing" / today_ist().strftime("%d-%m-%Y") / "JournalDownloader" / "output"
    out.mkdir(parents=True)
    (out / "50_2026.pdf.tmp").write_bytes(b"%PDF-")          # still downloading: ignored
    res = list(journal_pdf_sensor(build_sensor_context(instance=instance)))
    assert len(res) == 1 and isinstance(res[0], SkipReason)

    (out / "50_2026.pdf.tmp").rename(out / "50_2026.pdf")
    res = list(journal_pdf_sensor(build_sensor_context(instance=instance)))
    assert len(res) == 1 and isinstance(res[0], RunRequest)
    assert res[0].partition_key == today_ist().isoformat()
    assert res[0].run_key == f"{today_ist().isoformat()}:50_2026.pdf"


def _mock_sites(monkeypatch, config):
    from journal_dagster.core.components import design_pdf_downloader, designs_extractor, journal_downloader
    src = config / "src.pdf"
    make_journal_pdf(src)

    class Session:
        headers = {}

        def get(self, url, **kw):
            if "IPOJournal" in url:
                return Resp(text=JOURNAL_HTML)
            if "GetCaptchaImage" in url:
                return Resp(content=PNG, ctype="image/png")
            if "DesignView" in url:
                return Resp(text=GALLERY_HTML, url=url)
            if "ViewPdf" in url:
                return Resp(content=b"%PDF-1.4 drawing", ctype="application/pdf")
            raise AssertionError(url)

        def post(self, url, data=None, **kw):
            if "ViewJournal" in url:
                return Resp(content=src.read_bytes(), ctype="application/pdf")
            if "ViewPopupApplicationDetails" in url:
                return Resp(text=DETAILS_HTML.replace("388262-001", data["APPLICATION_NUMBER"]))
            raise AssertionError(url)

    for mod in (journal_downloader, designs_extractor, design_pdf_downloader):
        monkeypatch.setattr(mod, "new_session", lambda: Session())


def _mock_pdf2image(monkeypatch, config):
    """Stand-in for pdf2image: writes view images and its CSV report."""
    from journal_dagster.core.pdf2image import batch
    monkeypatch.setattr(batch, "LOG_DIR", config / "pdf2image_logs")

    def fake_main(argv):
        args = dict(zip(argv[::2], argv[1::2]))
        in_dir, out_dir = config.joinpath(args["--input"]), config.joinpath(args["--output"])
        batch.LOG_DIR.mkdir(parents=True, exist_ok=True)
        with open(batch.LOG_DIR / "extract_x_report.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["design", "status", "images", "seconds", "views", "skipped", "error", "moved_to"])
            for pdf in sorted(in_dir.glob("*.pdf")):
                for view in ("PERSPECTIVE_VIEW", "FRONT_VIEW", "TOP_VIEW", "ISOMETRIC_VIEW_1"):
                    (out_dir / f"{pdf.stem}-{view}.png").write_bytes(PNG)
                w.writerow([pdf.stem, "OK", 4, 0.1, "", "", "", ""])
        return 0
    monkeypatch.setattr(batch, "main", fake_main)


def test_full_run_in_dagster(monkeypatch, fake_api, config, instance):
    from journal_dagster.assets import ALL_ASSETS
    from journal_dagster.core.components import secondary_images_sql
    _mock_sites(monkeypatch, config)
    _mock_pdf2image(monkeypatch, config)
    monkeypatch.setattr(secondary_images_sql, "lookup_design_ids",
                        lambda nums: {n: i for i, n in enumerate(nums, start=100)})

    result = materialize(ALL_ASSETS, partition_key="2026-12-11", instance=instance)
    assert result.success

    out = config / "processing" / "11-12-2026"
    assert (out / "JournalRenewalsExtractor" / "output" / "sql" / "50_2026_renewals.sql").exists()
    assert len(list((out / "JournalDesignImageExtractor" / "output").glob("*.png"))) == 12   # nothing deleted
    assert not (out / "JournalDownloader" / "output" / "50_2026.pdf").exists()            # cleanup ran
    sql = (out / "DesignSecondaryImagesSQLGenerator" / "output" / "50_2026_secondary_images.sql").read_text()
    rows = [l for l in sql.splitlines() if l.startswith("INSERT")]
    assert len(rows) == 6                      # 3 designs x (FRONT_VIEW, TOP_VIEW); 2 views excluded
    body = "\n".join(rows)
    assert "'PERSPECTIVE_VIEW'" not in body and "ISOMETRIC_VIEW_1" not in body

    mat = result.asset_materializations_for_node("DesignSecondaryImagesSQLGenerator")[0]
    assert mat.metadata["primary_images"].value == 3 and mat.metadata["secondary_images"].value == 6
    # job API: every component created and closed its job record
    created = [c[1] for c in fake_api.calls if c[0] == "create_job"]
    assert set(created) == {"JournalDownloader", "JournalRenewalsExtractor", "JournalDesignsExtractor",
                            "JournalDesignPDFDownloader", "JournalDesignImageExtractor",
                            "JournalIngestionProcessor", "DesignSecondaryImagesSQLGenerator"}
    assert sum(1 for c in fake_api.calls if c[0] == "update_job") == 7


def test_failure_sends_report(monkeypatch, fake_api, config, instance):
    """A component that crashes fails the run; the failure sensor e-mails the report with the error."""
    import requests
    from journal_dagster import sensors
    from journal_dagster.assets import journal_downloader_asset
    from journal_dagster.core import http_utils
    from journal_dagster.core.components import journal_downloader

    class Down:
        headers = {}

        def get(self, url, **kw):
            raise requests.Timeout("site down")
    monkeypatch.setattr(journal_downloader, "new_session", lambda: Down())
    monkeypatch.setattr(http_utils.time, "sleep", lambda s: None)

    result = materialize([journal_downloader_asset], partition_key="2026-12-11", instance=instance,
                         raise_on_error=False)
    assert not result.success
    status = json.loads((config / "processing" / "11-12-2026" / "_status" / "JournalDownloader.json").read_text())
    assert status["status"] == "FAILED" and "site down" in status["error"]

    sent = {}
    monkeypatch.setattr(sensors, "report_and_notify",
                        lambda run_date, run_errors=None, send=True: sent.update(date=run_date, errors=run_errors)
                        or {"subject": "x"})
    run = instance.get_run_by_id(result.run_id)
    failure = instance.all_logs(result.run_id, of_type=DagsterEventType.RUN_FAILURE)[0].dagster_event
    ctx = build_run_status_sensor_context(sensor_name="pipeline_failure_email", dagster_event=failure,
                                          dagster_instance=instance, dagster_run=run).for_run_failure()
    sensors.pipeline_failure_email(ctx)
    assert str(sent["date"]) == "2026-12-11"
    assert any("JournalDownloader" in e and "site down" in e for e in sent["errors"])


def test_cleanup_keeps_pdf_when_a_design_failed(config):
    """Found on journal 51/2026: one design failed in JournalDesignsExtractor (no JSON, so nothing
    waited in ingestion) and the journal PDF was still deleted, so a rerun could not retry it."""
    from journal_dagster.core.components.ingestion_processor import cleanup_journal_pdf
    from journal_dagster.core.config import run_context
    ctx = run_context("18/12/2026")
    pdf = ctx.dir("JournalDownloader") / "51_2026.pdf"
    pdf.write_bytes(b"%PDF-")
    for comp, st in [("JournalIngestionProcessor", "SUCCEEDED"), ("JournalRenewalsExtractor", "SUCCEEDED"),
                     ("JournalDesignPDFDownloader", "SUCCEEDED"), ("JournalDesignsExtractor", "PARTIAL_SUCCESS")]:
        (ctx.status_dir / f"{comp}.json").write_text(json.dumps({"status": st}), encoding="utf-8")
    req = ("JournalDesignsExtractor", "JournalRenewalsExtractor", "JournalDesignPDFDownloader")
    r = cleanup_journal_pdf("18/12/2026", required_ok=req)
    assert not r["deleted"] and pdf.exists() and "JournalDesignsExtractor is PARTIAL_SUCCESS" in r["blockers"]
    (ctx.status_dir / "JournalDesignsExtractor.json").write_text(json.dumps({"status": "SUCCEEDED"}), encoding="utf-8")
    assert cleanup_journal_pdf("18/12/2026", required_ok=req)["deleted"] and not pdf.exists()


def test_skipped_rerun_keeps_earlier_status(fake_api, config):
    from journal_dagster.core.config import run_context
    from journal_dagster.core.tracking import ComponentRun, NothingToProcess
    ctx = run_context("18/12/2026")
    with ComponentRun("JournalIngestionProcessor", ctx, journal_no="51/2026") as run:
        run.ok("a")
    with ComponentRun("JournalIngestionProcessor", ctx, journal_no="51/2026"):
        raise NothingToProcess("no design JSON/image pairs to ingest")
    d = json.loads((ctx.status_dir / "JournalIngestionProcessor.json").read_text(encoding="utf-8"))
    assert d["status"] == "SUCCEEDED" and d["succeeded_count"] == 1 and "nothing left to do" in d["warnings"][-1]
