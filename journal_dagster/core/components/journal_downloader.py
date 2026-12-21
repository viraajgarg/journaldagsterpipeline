"""1. JournalDownloader

Finds today's row (Date of Publication == today, dd/MM/yyyy) on the IP India journal page,
submits the last 'Part IV/V/VI/VII - Designs' download form of that row, and saves the PDF as
{processing}/{dd-MM-yyyy}/JournalDownloader/output/{JournalNo}.pdf.tmp, renamed to
{JournalNo}.pdf once fully written. JournalNo '50/2026' gives the file name '50_2026.pdf'.

Timeouts / connection errors on the journal site are retried `journal_site.retries` (10) times
before the exception is logged.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import urljoin

from bs4 import BeautifulSoup

import requests

from ..config import run_context, settings
from ..http_utils import looks_like_pdf, new_session, with_retries, write_atomic
from ..tracking import ComponentRun, NothingToProcess

COMPONENT = "JournalDownloader"
JOURNAL_NO = re.compile(r"^\s*(\d{1,2})\s*/\s*(\d{4})\s*$")


@dataclass
class DownloadForm:
    label: str
    action: str
    method: str
    fields: dict


@dataclass
class JournalRow:
    journal_no: str              # '50/2026'
    publication_date: str        # '11/12/2026'
    forms: list[DownloadForm]

    @property
    def file_stem(self) -> str:  # '50_2026'
        return self.journal_no.replace("/", "_").replace(" ", "")


def parse_journal_page(html: str, base_url: str) -> list[JournalRow]:
    soup = BeautifulSoup(html, "html.parser")
    table = None
    for t in soup.find_all("table"):
        headers = " ".join(th.get_text(" ", strip=True) for th in t.find_all("th"))
        if "Journal No" in headers and "Date of Publication" in headers:
            table = t
            break
    if table is None:
        raise ValueError("journal table (Journal No. / Date of Publication) not found on the page")

    header_cells = [th.get_text(" ", strip=True) for th in table.find("tr").find_all(["th", "td"])]
    def col(name: str) -> int:
        for i, h in enumerate(header_cells):
            if h.lower().startswith(name.lower()):
                return i
        raise ValueError(f"column {name!r} not found in {header_cells}")
    c_no, c_pub, c_dl = col("Journal No"), col("Date of Publication"), col("Download")

    rows: list[JournalRow] = []
    for tr in table.find_all("tr"):
        tds = tr.find_all("td", recursive=False)
        if len(tds) <= max(c_no, c_pub, c_dl):
            continue
        forms: list[DownloadForm] = []
        for form in tds[c_dl].find_all("form"):
            fields = {i.get("name"): i.get("value", "") for i in form.find_all("input") if i.get("name")}
            button = form.find("button") or form.find("input", {"type": "submit"})
            label = (button.get_text(" ", strip=True) if button and button.name == "button"
                     else (button.get("value", "") if button else ""))
            forms.append(DownloadForm(re.sub(r"\s+", " ", label).strip(),
                                      urljoin(base_url, form.get("action", "")),
                                      (form.get("method") or "post").lower(), fields))
        for a in tds[c_dl].find_all("a", href=True):  # in case the site switches to plain links
            forms.append(DownloadForm(re.sub(r"\s+", " ", a.get_text(" ", strip=True)),
                                      urljoin(base_url, a["href"]), "get", {}))
        rows.append(JournalRow(tds[c_no].get_text(strip=True), tds[c_pub].get_text(strip=True), forms))
    return rows


def pick_design_form(row: JournalRow, parts: list[str]) -> DownloadForm | None:
    """The last form whose label is one of the configured 'Part N - Designs' parts."""
    def norm(s: str) -> str:
        return re.sub(r"\s*-\s*", " - ", re.sub(r"\s+", " ", s)).strip().lower()
    wanted = {norm(p) for p in parts}
    matches = [f for f in row.forms if norm(f.label) in wanted]
    if not matches:  # label typos on the site: any form ending in 'Designs'
        matches = [f for f in row.forms if re.search(r"designs?\s*$", f.label, re.I)]
    return matches[-1] if matches else None


def run(run_date=None) -> dict:
    ctx = run_context(run_date)
    cfg = settings()["journal_site"]

    with ComponentRun(COMPONENT, ctx) as tracker:
        existing = ctx.journal_pdf()
        if existing:
            tracker.start_job(existing.stem.replace("_", "/"))
            tracker.warn(f"{existing.name} already downloaded; not downloading again")
            tracker.ok(existing.name)
            ctx.write_state(journal_no=existing.stem.replace("_", "/"), journal_pdf=str(existing))
        else:
            _download(ctx, cfg, tracker)
    return tracker.summary()


def _download(ctx, cfg, tracker) -> None:
    session = new_session()
    timeout = cfg.get("timeout_seconds", 120)
    retries = cfg.get("retries", 10)
    backoff = cfg.get("retry_backoff_seconds", 15)
    log = tracker.log
    out_dir = ctx.dir(COMPONENT)

    page = with_retries(lambda: session.get(cfg["list_url"], timeout=timeout), retries=retries,
                        what=f"GET {cfg['list_url']}", logger=log, backoff=backoff)
    rows = parse_journal_page(page.text, cfg["list_url"])
    today = [r for r in rows if r.publication_date == ctx.publication_text]
    if not today:
        raise NothingToProcess(f"no journal with Date of Publication {ctx.publication_text} "
                               f"(latest is {rows[0].journal_no} on {rows[0].publication_date})"
                               if rows else "journal table is empty")
    row = today[0]
    if not JOURNAL_NO.match(row.journal_no):
        tracker.warn(f"unexpected Journal No format {row.journal_no!r}")
    tracker.start_job(row.journal_no)
    tracker.metric("journal_no", row.journal_no)

    form = pick_design_form(row, cfg["design_parts"])
    if not form:
        raise ValueError(f"journal {row.journal_no}: no 'Part IV/V/VI/VII - Designs' download in "
                         f"{[f.label for f in row.forms]}")
    log.info("journal %s (%s): downloading %r", row.journal_no, row.publication_date, form.label)

    def fetch():
        if form.method == "get":
            return session.get(form.action, params=form.fields or None, timeout=timeout, stream=True)
        return session.post(form.action, data=form.fields, timeout=timeout, stream=True,
                            headers={"Referer": cfg["list_url"]})

    target = out_dir / f"{row.file_stem}.pdf"
    # the stream itself can time out half-way: retry the whole download
    def download():
        resp = with_retries(fetch, retries=retries, what=f"download {form.label}", logger=log,
                            backoff=backoff)
        write_atomic(target, resp.iter_content(1024 * 256), validate=looks_like_pdf)
        return resp
    # Connection timeouts are retried inside download(); a stream cut off half-way
    # (timeout while reading the body) restarts the whole download, at most 3 times.
    for attempt in range(1, 4):
        try:
            download()
            break
        except (requests.Timeout, requests.ConnectionError,
                requests.exceptions.ChunkedEncodingError) as exc:
            if attempt == 3:
                log.error("download of %s failed", target.name, exc_info=exc)
                raise
            log.warning("download interrupted (%s), restarting (%d/3)", exc, attempt)

    size_mb = target.stat().st_size / 1024 / 1024
    log.info("saved %s (%.1f MB)", target, size_mb)
    tracker.metric("pdf", target.name)
    tracker.metric("size_mb", round(size_mb, 1))
    tracker.ok(target.name)
    ctx.write_state(journal_no=row.journal_no, journal_pdf=str(target), journal_part=form.label)
