# journaldagsterpipeline

A pipeline for the weekly IP India Designs journal, built on **Dagster (open source)**. It runs
natively on Windows. Everything that changes is in `config/pipeline_config.yaml`: the
schedule, paths, retries, the excluded views and the e-mail settings.

```
                     ┌─> JournalRenewalsExtractor ───────────────────────────────────┐
JournalDownloader ──>├─> JournalDesignsExtractor ──> JournalIngestionProcessor ──────┼─> JournalPdfCleanup
  (schedule)         └─> JournalDesignPDFDownloader ─┬───────────────────────────────┘
        │                                            └─> JournalDesignImageExtractor ──┐
        │                          JournalIngestionProcessor ──────────────────────────┴─> DesignSecondaryImagesSQLGenerator
        └── {JournalNo}.pdf appears ──> journal_pdf_sensor starts journal_processing_job
```

| Dagster object | What it does |
| --- | --- |
| `friday_journal_schedule` | `0 17 * * 5`: **5:00 pm every Friday, IST**. Runs `journal_download_job` (JournalDownloader). |
| `saturday_fallback_schedule` | `0 12 * * 6`: **Saturday 12:00 noon**. Downloads *Friday's* journal, but only if Friday's JournalDownloader did not succeed (the run did not happen, failed, or the journal was not up yet). |
| `journal_pdf_sensor` | The listener. Once a finished `{JournalNo}.pdf` (never a `.pdf.tmp`) is in `JournalDownloader/output`, it starts `journal_processing_job` for that date. |
| `journal_processing_job` | Components 2 to 7. **Renewals, DesignsExtractor and DesignPDFDownloader run in parallel** (multiprocess executor). |
| `pipeline_failure_email` | Global exception handler. When any run fails, it e-mails consult.ai@vikramgarg.in a report: each component's status (SUCCEEDED / PARTIAL_SUCCESS / FAILED / SKIPPED / NOT RUN), its failed items with reasons, and the error tracebacks. |
| `pipeline_success_email` | Sends the same report when a processing run ends, and when a download run found no journal. |

Each run is one **partition** = the journal's Date of Publication (`yyyy-MM-dd`). It works in
`c:/workarea/processing/{dd-MM-yyyy}/{Component}/...`. The report is also saved in
`processing/{dd-MM-yyyy}/_status/report.html`. Logs are in `logs/{dd-MM-yyyy}/{Component}.log` and also
appear in the Dagster UI.

Each component calls `POST /api/v1/job/journal` (`job_status` STARTED, `start_time` now) when it
starts, and `PUT /api/v1/job/journal` (`end_time`, final `job_status`) when it ends.

**No SQL is executed.** The renewals SQL and the secondary-images SQL are only written to files,
for you to run yourself. Designs are created only through the API. The secondary-images step reads
`"ID"` from `DESIGN_DETAIL` with a read-only `SELECT`. No image is deleted.

## Setup (once)

```powershell
cd C:\workarea\design\journaldagsterpipeline
uv venv --python 3.12 .venv
uv pip install --python .venv\Scripts\python.exe -e ".[dev]"
```

`.env` (copied from the Airflow project) holds `JOURNAL_API_EMAIL` / `JOURNAL_API_PASSWORD`, `DATABASE_URL` and the
e-mail settings (`SUPPORT_ALIAS_EMAIL`, `SUPPORT_ALIAS_EMAIL_NAME`, `SERVICE_ACCOUNT_FILE`, `SCOPES`).
See `.env.example`. The service account needs domain-wide delegation for `gmail.send` so it can
send as support@vikramgarg.in.

## Start

```powershell
powershell -ExecutionPolicy Bypass -File C:\workarea\design\journaldagsterpipeline\scripts\start_dagster.ps1
```

This starts the UI on http://localhost:3000 and the daemon. **Schedules and sensors fire only while it
is running**, so keep it running (for example, start it at logon with Task Scheduler). Instance
data (run history, schedule state) is kept in `dagster_home/`.

## Running by hand

* **UI:** *Jobs → journal_download_job → Materialize*, pick the partition (the publication date).
  The sensor then starts the processing job. To test with a few designs, launch
  `journal_processing_job` with this config:
  `ops: {JournalDesignsExtractor: {config: {limit: 5}}, JournalDesignPDFDownloader: {config: {limit: 5}}}`
* **Without Dagster:**
  ```powershell
  .venv\Scripts\python scripts\run_component.py all --date 18/12/2026 --no-email
  .venv\Scripts\python scripts\run_component.py JournalDesignsExtractor --date 18/12/2026 --limit 5
  ```
* **Tests (offline):** `.venv\Scripts\python -m pytest -q`

Reruns are safe. Files already downloaded, extracted or ingested are skipped
(`_status/ingested.txt`, `_status/ingestion_progress.json`).

## Notes

* `journal_dagster/core/` is the component code from `C:\workarea\design\journalpipeline` (Airflow),
  with four fixes found when it was run against the live site on 19/12/2026:
  1. **All Views links.** The link sits in the middle of its design's block, so the old "nearest
     link" matching gave designs their neighbour's PDF. Links are now assigned by block (checked:
     800/800 designs of journal 49/2026 match an independent PyMuPDF reading).
  2. **Design Number wrapped over two lines** ("Design / 409098-001 / Number"). Three designs of
     49/2026 were missed before this fix.
  3. **The All Views link opens a viewer page.** The PDF is the page's `<iframe src=".../Pdf/ViewPdf...">`, and that is what is downloaded now.
  4. **Design details.** The live popup uses label pairs (`<label>Article Name: </label><label>X</label>`).
     Article name, class, journal number and date are read from these now, and the priority columns are mapped correctly.
* `journal_dagster/core/pdf2image/` is copied from `C:\workarea\pdf2Image\implementation\pdf2image`.
  Only the paths in `batch.py` changed (default input/output = today's JournalDesignImageExtractor
  folders, logs in `logs\JournalDesignImageExtractor`). `scripts/run_extract.py` is its entry point.
* **JournalDesignPDFDownloader** waits for `{JournalNo}.pdf` in `JournalDownloader/output`, where that
  file is written. The spec names its own output folder, but the file never appears there.
* **Deleting the journal PDF** is the last step of JournalIngestionProcessor. In Dagster it is the
  `JournalPdfCleanup` asset, so the PDF is deleted only after every component that reads it has
  succeeded. If anything failed or partly failed, the PDF is kept so that a rerun can retry.
* **Secondary images:** the `"IMAGE"` value is the file's full path in
  `JournalDesignImageExtractor/output`. Existing rows in `designs."IMAGES"` use `C:\workarea\images\{name}`.
  To match them, set `secondary_images.image_root: 'C:\workarea\images\'` in the config.
* `class` is stored as the design search site shows it, for example `11-01-JEWELLERY`, as in `journaldataingestion`.
