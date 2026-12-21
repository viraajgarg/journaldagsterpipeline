"""2. JournalRenewalsExtractor

Reads the COPYRIGHT PUBLICATION table of {JournalNo}.pdf (columns REGISTERED DESIGN NUMBERS and
RENEWED ON), appends '-001' to numbers without '-', converts RENEWED ON (dd-MM-yyyy) to the
PostgreSQL date format yyyy-MM-dd and writes one UPDATE per row to
{processing}/{dd-MM-yyyy}/JournalRenewalsExtractor/output/sql/{JournalNo}_renewals.sql.
Nothing is executed against the database.
"""
from __future__ import annotations

from datetime import datetime

from ..config import run_context
from ..journal_pdf import ParseReport, find_renewals, renewal_sql
from ..tracking import ComponentRun, NothingToProcess

COMPONENT = "JournalRenewalsExtractor"


def run(run_date=None) -> dict:
    ctx = run_context(run_date)
    with ComponentRun(COMPONENT, ctx, journal_no=ctx.journal_no()) as tracker:
        pdf = ctx.journal_pdf()
        if not pdf:
            raise NothingToProcess("no journal PDF in JournalDownloader/output")
        report = ParseReport()
        renewals = find_renewals(pdf, report)
        tracker.metric("section_pages", report.section_pages)
        for p in report.problems:
            tracker.warn(p)

        sql_dir = ctx.dir(COMPONENT, "output", "sql")
        target = sql_dir / f"{pdf.stem}_renewals.sql"
        lines = [f"-- {COMPONENT}: journal {ctx.journal_no()} ({pdf.name})",
                 f"-- generated {datetime.now():%Y-%m-%d %H:%M:%S}, {len(renewals)} row(s)"]
        for r in renewals:
            lines.append(renewal_sql(r))
            tracker.ok(r.design_number)
        if renewals:
            tmp = target.with_name(target.name + ".tmp")
            tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
            tmp.replace(target)
            tracker.log.info("%d UPDATE statement(s) -> %s", len(renewals), target)
        elif report.section_found:
            tracker.warn("COPYRIGHT PUBLICATION found but no rows could be read")
        else:
            tracker.log.info("no COPYRIGHT PUBLICATION section in this journal; no SQL written")
        tracker.metric("sql_rows", len(renewals))
        tracker.metric("sql_file", str(target) if renewals else None)
    return tracker.summary()
