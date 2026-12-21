"""Global exception handler / run report.

Collects {processing}/{date}/_status/*.json written by every component (and by the Dagster
run-failure sensor), builds one summary of successes, partial failures and failures, and e-mails
it through the Gmail API with the service account (domain-wide delegation, sending as
SUPPORT_ALIAS_EMAIL). The report is also saved next to the status files.
"""
from __future__ import annotations

import base64
import html
import json
import logging
import os
from email.message import EmailMessage
from email.utils import formataddr

from .config import COMPONENTS, local_path, run_context, settings

log = logging.getLogger(__name__)

COLOURS = {"SUCCEEDED": "#1e7e34", "PARTIAL_SUCCESS": "#b8860b", "FAILED": "#c0392b",
           "SKIPPED": "#6c757d", "NOT RUN": "#6c757d"}


def collect(ctx) -> list[dict]:
    rows = []
    for comp in COMPONENTS:
        f = ctx.status_dir / f"{comp}.json"
        if f.exists():
            rows.append(json.loads(f.read_text(encoding="utf-8")))
        else:
            rows.append({"component": comp, "status": "NOT RUN", "succeeded_count": 0, "failed_count": 0,
                         "failures": [], "warnings": [], "metrics": {}, "error": None})
    return rows


def overall_status(rows: list[dict]) -> str:
    statuses = {r["status"] for r in rows}
    if "FAILED" in statuses:
        return "FAILED"
    if "PARTIAL_SUCCESS" in statuses or ("NOT RUN" in statuses and statuses - {"NOT RUN", "SKIPPED"}):
        return "PARTIAL_SUCCESS"
    if statuses <= {"SKIPPED", "NOT RUN"}:
        return "SKIPPED"
    return "SUCCEEDED"


def render(ctx, rows: list[dict], run_errors: list[str] | None = None) -> tuple[str, str, str]:
    overall = overall_status(rows)
    journal = next((r.get("journal_no") for r in rows if r.get("journal_no")), None) or ctx.journal_no() or "-"
    subject = f"[Journal pipeline] {overall} - journal {journal} - {ctx.folder_name}"

    text = [subject, ""]
    h = [f"<h2>Journal pipeline run {html.escape(ctx.folder_name)} (journal {html.escape(journal)})</h2>",
         f"<p>Overall status: <b style='color:{COLOURS.get(overall, '#000')}'>{overall}</b></p>",
         "<table border='1' cellpadding='5' cellspacing='0' style='border-collapse:collapse;font-family:Arial;font-size:13px'>",
         "<tr style='background:#eee'><th>Component</th><th>Status</th><th>OK</th><th>Failed</th><th>Details</th></tr>"]
    for r in rows:
        metrics = ", ".join(f"{k}: {v}" for k, v in (r.get("metrics") or {}).items()
                            if not isinstance(v, (list, dict)))
        h.append(f"<tr><td>{r['component']}</td>"
                 f"<td style='color:{COLOURS.get(r['status'], '#000')};font-weight:bold'>{r['status']}</td>"
                 f"<td align='right'>{r.get('succeeded_count', 0)}</td><td align='right'>{r.get('failed_count', 0)}</td>"
                 f"<td>{html.escape(metrics)}</td></tr>")
        text.append(f"{r['component']:<36} {r['status']:<16} ok={r.get('succeeded_count', 0)} "
                    f"failed={r.get('failed_count', 0)}  {metrics}")
    h.append("</table>")

    for r in rows:
        if not (r.get("error") or r.get("failures") or r.get("warnings")):
            continue
        h.append(f"<h3>{r['component']}</h3>")
        text += ["", f"== {r['component']} =="]
        if r.get("error"):
            h.append(f"<p><b>Error</b></p><pre style='background:#f8f8f8'>{html.escape(r['error'])}</pre>")
            text.append("ERROR:\n" + r["error"])
        if r.get("failures"):
            h.append(f"<p><b>Failed items ({r.get('failed_count')})</b></p><ul>")
            for f in r["failures"][:100]:
                h.append(f"<li>{html.escape(f['item'])}: {html.escape(f['reason'])}</li>")
                text.append(f"  FAILED {f['item']}: {f['reason']}")
            if r.get("failed_count", 0) > 100:
                h.append(f"<li>... and {r['failed_count'] - 100} more (see the component log)</li>")
            h.append("</ul>")
        if r.get("warnings"):
            h.append("<p><b>Warnings</b></p><ul>" +
                     "".join(f"<li>{html.escape(w)}</li>" for w in r["warnings"][:50]) + "</ul>")
            text += [f"  WARN {w}" for w in r["warnings"][:50]]
    if run_errors:
        h.append("<h3>Dagster run errors</h3><ul>" +
                 "".join(f"<li><pre>{html.escape(e)}</pre></li>" for e in run_errors) + "</ul>")
        text += ["", "Dagster run errors:"] + run_errors
    return subject, "\n".join(text), "\n".join(h)


def send_email(subject: str, text: str, html_body: str) -> None:
    from google.auth.transport.requests import AuthorizedSession
    from google.oauth2 import service_account

    cfg = settings()["email"]
    sender = os.environ.get("SUPPORT_ALIAS_EMAIL", cfg["sender"])
    sender_name = os.environ.get("SUPPORT_ALIAS_EMAIL_NAME", cfg.get("sender_name", "Support"))
    key_file = os.environ.get("SERVICE_ACCOUNT_FILE") or settings()["paths"]["service_account_file"]
    scopes = os.environ.get("SCOPES", ",".join(cfg["scopes"])).split(",")

    creds = service_account.Credentials.from_service_account_file(str(local_path(key_file)), scopes=scopes,
                                                                  subject=sender)
    msg = EmailMessage()
    msg["From"] = formataddr((sender_name, sender))
    msg["To"] = ", ".join(cfg["to"])
    msg["Subject"] = subject
    msg.set_content(text)
    msg.add_alternative(html_body, subtype="html")
    raw = base64.urlsafe_b64encode(msg.as_bytes()).decode()
    r = AuthorizedSession(creds).post("https://gmail.googleapis.com/gmail/v1/users/me/messages/send",
                                      json={"raw": raw}, timeout=60)
    if r.status_code >= 400:
        raise RuntimeError(f"Gmail send failed: HTTP {r.status_code} {r.text[:500]}")


def report_and_notify(run_date=None, run_errors: list[str] | None = None, send: bool = True) -> dict:
    ctx = run_context(run_date)
    rows = collect(ctx)
    subject, text, html_body = render(ctx, rows, run_errors)
    (ctx.status_dir / "report.html").write_text(html_body, encoding="utf-8")
    (ctx.status_dir / "report.txt").write_text(text, encoding="utf-8")
    log.info("\n%s", text)
    if send:
        try:
            send_email(subject, text, html_body)
            log.info("report e-mailed to %s", settings()["email"]["to"])
        except Exception:
            log.exception("could not send the report e-mail; it is saved in %s", ctx.status_dir)
            raise
    return {"overall": overall_status(rows), "subject": subject}
