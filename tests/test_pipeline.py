"""Offline tests: synthetic journal PDF, captured journal-page HTML, mocked HTTP and API.

    python -m pytest tests -q
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


@pytest.fixture(autouse=True)
def config(tmp_path, monkeypatch):
    cfg = yaml.safe_load((ROOT / "config" / "pipeline_config.yaml").read_text(encoding="utf-8"))
    cfg["paths"]["processing_root"] = str(tmp_path / "processing")
    cfg["paths"]["log_dir"] = str(tmp_path / "logs")
    cfg["design_search"]["pause_between_designs_seconds"] = 0
    f = tmp_path / "cfg.yaml"
    f.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    monkeypatch.setenv("JOURNAL_PIPELINE_CONFIG", str(f))
    from journal_dagster.core import config as c
    monkeypatch.setattr(c, "CONFIG_FILE", f)
    c.settings.cache_clear()
    yield tmp_path
    c.settings.cache_clear()


class FakeApi:
    def __init__(self):
        self.calls = []

    def create_job(self, name, journal, pub):
        self.calls.append(("create_job", name, journal, pub.isoformat()))
        return len(self.calls)

    def update_job(self, job_id, status):
        self.calls.append(("update_job", job_id, status))

    def create_design(self, data, images):
        self.calls.append(("design", data["design_num_id"], [i.name for i in images]))
        return {"id": 1}

    def dino_embedding(self, img, name, meta):
        self.calls.append(("dino", name))

    def premium_embedding(self, img, name, meta):
        self.calls.append(("premium", name))

    def siglip_embedding(self, design):
        self.calls.append(("siglip", design))


@pytest.fixture
def fake_api(monkeypatch):
    api = FakeApi()
    from journal_dagster.core import tracking
    monkeypatch.setattr(tracking, "DesignApi", lambda: api)
    return api


def make_journal_pdf(path: Path) -> None:
    from reportlab.lib.pagesizes import A4
    from reportlab.pdfgen import canvas

    c = canvas.Canvas(str(path), pagesize=A4)
    w, h = A4
    c.setFont("Helvetica-Bold", 14)
    c.drawString(200, h - 60, "COPYRIGHT PUBLICATION")
    c.setFont("Helvetica", 10)
    y = h - 100
    xs = [60, 140, 330]
    for row in [("SL. NO.", "REGISTERED DESIGN NUMBERS", "RENEWED ON"),
                ("1", "388262", "03-11-2026"), ("2", "401122-002", "15-10-2026"), ("3", "377001", "01-12-2026")]:
        for x, cell in zip(xs, row):
            c.drawString(x + 4, y + 6, cell)
        for x0, x1 in zip(xs, xs[1:] + [480]):
            c.rect(x0, y, x1 - x0, 20)
        y -= 20
    c.showPage()

    c.setFont("Helvetica-Bold", 14)
    c.drawString(200, h - 60, "REGISTRATION OF DESIGNS")
    c.setFont("Helvetica", 10)
    y = h - 110
    for number in ["388262-001", "388263", "390001-002"]:
        c.drawString(60, y, "All Views")
        c.linkURL(f"https://search.ipindia.gov.in/DesignApplicationStatus/DesignView/{number.split('-')[0]}",
                  (58, y - 3, 110, y + 10))
        c.drawString(130, y, "Design Number")
        c.drawString(260, y, number)
        c.drawString(130, y - 15, "Date of Filing")
        c.drawString(260, y - 15, "01/02/2026")
        y -= 80
    c.showPage()
    c.save()


JOURNAL_HTML = """<table><thead><tr><th>Sr. No.</th><th>Journal No.</th><th>Date of Publication</th>
<th>Date of Availability</th><th>Download</th></tr></thead><tbody>
<tr><td>1</td><td>50/2026</td><td>11/12/2026</td><td>11/12/2026</td><td class="table-grid">
<form action="/IPOJournal/Journal/ViewJournal" method="post" target="_blank"><input type="hidden" name="FileName" value="a 1st part.pdf"><button type="submit" class="btn btn-link">
Part I <img src="/IPOJournal/Images/file-pdf.png"></button></form>
<form action="/IPOJournal/Journal/ViewJournal" method="post" target="_blank"><input type="hidden" name="FileName" value="ipo-docs\\PAT\\2026\\50_2026\\Official Journal (50-2026) 11.12.2026 Design.pdf"><button type="submit" class="btn btn-link">
Part IV - Designs <img src="/IPOJournal/Images/file-pdf.png"></button></form></td></tr>
<tr><td>2</td><td>49/2026</td><td>04/12/2026</td><td>04/12/2026</td><td class="table-grid"></td></tr>
</tbody></table>"""

DETAILS_HTML = """<div><table class="table">
<tr><td>Design Number</td><td>388262-001</td></tr>
<tr><td>Article Name</td><td>BOTTLE</td></tr>
<tr><td>Class</td><td>09-01</td></tr>
<tr><td>Date of Filing</td><td>01/02/2026</td></tr>
<tr><td>Journal Number</td><td>50/2026</td></tr>
<tr><td>Journal Date</td><td>11/12/2026</td></tr>
<tr><td>Applicants Detail</td><td><table><tr><th>Name</th><th>Address</th></tr>
<tr><td>ACME LTD</td><td>MUMBAI, INDIA</td></tr></table></td></tr>
<tr><td>Priority Detail</td><td><table><tr><th>Priority Number</th><th>Country</th><th>Priority Date</th></tr>
<tr><td>US 29/123</td><td>USA</td><td>05/01/2026</td></tr></table></td></tr>
<tr><td>Image</td><td><img src="/DesignSearch/Images/388262.jpg"></td></tr>
</table></div>"""

PNG = b"\x89PNG\r\n\x1a\n" + b"\0" * 200

GALLERY_HTML = """<html><body><img src="/AllRepresentationsheetview/images/logo.png">
<iframe src="/AllRepresentationsheetview/Pdf/ViewPdf?fid=abc%3D&amp;aid=def%3D" class="pdf"></iframe></body></html>"""

# Shape of the live ViewPopupApplicationDetails page (19/12/2026): label pairs in div.row
LIVE_DETAILS_HTML = """<div id="divApplicationDetail"><section id="divDataShow">
<div class="row"><div class="col-lg-12"><img src="/DesignSearch/DesignSearch/GetCaptchaImage?application_number=388262-001"></div></div>
<div class="row"><div class="col-lg-4"><label class="control-label">Design Number: </label></div>
 <div class="col-lg-8"><label class="control-label">   388262-001</label></div></div>
<div class="row"><div class="col-lg-4"><label>Filing Date: </label></div><div class="col-lg-8"><label> 13-06-2023 16:00:08</label></div></div>
<div class="row"><div class="col-lg-4"><label>Article Name: </label></div><div class="col-lg-8"><label>    JEWELLERY</label></div></div>
<div class="row"><div class="col-lg-4"><label>Class: </label></div><div class="col-lg-8"><label>    11-01-JEWELLERY</label></div></div>
<div class="row"><div class="col-lg-4"><label>Journal Number: </label></div><div class="col-lg-8"><label>    49/2026   </label></div></div>
<div class="row"><div class="col-lg-4"><label>Journal Date: </label></div><div class="col-lg-8"><label>    04-12-2026 00:00:00</label></div></div>
<section id="divApplicantData"><h4 class="box-title">Applicant Detail</h4>
<table id="tblobjApplicantList"><thead><tr><th>Sl. No.</th><th>APPLICANT NAME</th><th>APPLICANT ADDRESS</th></tr></thead>
<tbody><tr><td> 1 </td><td> Moon Limited </td><td> Venture House, London </td></tr></tbody></table></section>
<section id="divPCTPriority"><h4 class="box-title">Priority Details</h4>
<table id="tblPCTPriority"><thead><tr><th>Sl. No.</th><th>APPLICATION NUMBER</th><th>COUNTRY NAME </th>
<th>DATE OF FILING CONVENTION COUNTRY </th></tr></thead>
<tbody><tr><td>1</td><td>6249718</td><td>U.K.</td><td>14-12-2022 00:00:00</td></tr></tbody></table></section>
</section></div>"""


# ------------------------------------------------------------------------- tests
def test_design_number_normalisation():
    from journal_dagster.core.config import normalise_design_number
    assert normalise_design_number("388262") == "388262-001"
    assert normalise_design_number("388262-002") == "388262-002"


def test_journal_page_parsing():
    from journal_dagster.core.components.journal_downloader import parse_journal_page, pick_design_form
    rows = parse_journal_page(JOURNAL_HTML, "https://search.ipindia.gov.in/IPOJournal/Journal/Patent")
    assert rows[0].journal_no == "50/2026" and rows[0].publication_date == "11/12/2026"
    form = pick_design_form(rows[0], ["Part IV - Designs", "Part V - Designs"])
    assert form.label == "Part IV - Designs"
    assert form.action == "https://search.ipindia.gov.in/IPOJournal/Journal/ViewJournal"
    assert form.fields["FileName"].endswith("Design.pdf")
    assert rows[0].file_stem == "50_2026"


def test_pdf_parsing(tmp_path):
    from journal_dagster.core.journal_pdf import find_design_entries, find_renewals, renewal_sql
    pdf = tmp_path / "50_2026.pdf"
    make_journal_pdf(pdf)
    entries = find_design_entries(pdf)
    assert [e.design_number for e in entries] == ["388262-001", "388263-001", "390001-002"]
    assert all(e.all_views_url and e.design_number.split("-")[0] in e.all_views_url for e in entries)
    renewals = find_renewals(pdf)
    sql = sorted(renewal_sql(r) for r in renewals)
    assert sql == sorted([
        'update designs."DESIGN_DETAIL" set "RENEWED_DATE"=\'2026-11-03\' where "DESIGN_NUM_ID"=\'388262-001\';',
        'update designs."DESIGN_DETAIL" set "RENEWED_DATE"=\'2026-12-01\' where "DESIGN_NUM_ID"=\'377001-001\';',
        'update designs."DESIGN_DETAIL" set "RENEWED_DATE"=\'2026-10-15\' where "DESIGN_NUM_ID"=\'401122-002\';',
    ])


def test_details_parsing():
    from journal_dagster.core.design_details import parse_details
    d = parse_details(DETAILS_HTML, "388262-001", "https://search.ipindia.gov.in/x", "388262-001.png")
    assert d["article_name"] == "BOTTLE" and d["class"] == "09-01"
    assert d["journal_num"] == "50/2026"
    assert d["journal_date"] == "2026-12-11T00:00:00"
    assert d["filing_date"] == "2026-02-01T00:00:00"
    assert d["applicants"] == [{"applicant_name": "ACME LTD", "applicant_address": "MUMBAI, INDIA"}]
    assert d["priorities"][0]["country_name"] == "USA"
    assert d["image_src"].endswith("/DesignSearch/Images/388262.jpg")
    assert d["missing_fields"] == []


class Resp:
    def __init__(self, content=b"", text="", status=200, ctype="text/html", url=""):
        self.content, self.text, self.status_code, self.url = content, text, status, url
        self.headers = {"Content-Type": ctype}

    def raise_for_status(self):
        pass

    def iter_content(self, n):
        yield self.content


def test_full_chain(monkeypatch, fake_api, config):
    from journal_dagster.core import http_utils
    from journal_dagster.core.components import (designs_extractor, design_pdf_downloader, ingestion_processor,
                                            journal_downloader, renewals_extractor, secondary_images_sql)
    pdf_bytes_path = config / "src.pdf"
    make_journal_pdf(pdf_bytes_path)

    class Session:
        headers = {}

        def get(self, url, **kw):
            if "IPOJournal" in url:
                return Resp(text=JOURNAL_HTML)
            if "GetCaptchaImage" in url:
                return Resp(content=PNG, ctype="image/png")
            if "DesignView" in url:     # viewer page, like .../Pdf/Gallery on the live site
                return Resp(text=GALLERY_HTML, url=url)
            if "ViewPdf" in url:
                return Resp(content=b"%PDF-1.4 drawing", ctype="application/pdf")
            raise AssertionError(url)

        def post(self, url, data=None, **kw):
            if "ViewJournal" in url:
                return Resp(content=pdf_bytes_path.read_bytes(), ctype="application/pdf")
            if "ViewPopupApplicationDetails" in url:
                return Resp(text=DETAILS_HTML.replace("388262-001", data["APPLICATION_NUMBER"]))
            raise AssertionError(url)

    for mod in (journal_downloader, designs_extractor, design_pdf_downloader):
        monkeypatch.setattr(mod, "new_session", lambda: Session())

    date = "11/12/2026"
    s = journal_downloader.run(date)
    assert s["status"] == "SUCCEEDED", s
    out = config / "processing" / "11-12-2026"
    assert (out / "JournalDownloader" / "output" / "50_2026.pdf").exists()
    assert not list((out / "JournalDownloader" / "output").glob("*.tmp"))

    assert renewals_extractor.run(date)["metrics"]["sql_rows"] == 3
    sql = (out / "JournalRenewalsExtractor" / "output" / "sql" / "50_2026_renewals.sql").read_text()
    assert "RENEWED_DATE\"='2026-11-03'" in sql

    s = designs_extractor.run(date)
    assert s["status"] == "SUCCEEDED" and s["succeeded_count"] == 3, s
    js = json.loads((out / "JournalDesignsExtractor" / "output" / "388263-001.json").read_text())
    assert js["design_num_id"] == "388263-001" and js["image"] == "388263-001.png"

    s = design_pdf_downloader.run(date)
    assert s["status"] == "SUCCEEDED", s
    assert (out / "JournalDesignPDFDownloader" / "output" / "390001-002.pdf").exists()

    s = ingestion_processor.run(date)
    assert s["status"] == "SUCCEEDED", s
    kinds = [c[0] for c in fake_api.calls]
    assert kinds.count("design") == 3 and kinds.count("siglip") == 3
    assert not list((out / "JournalIngestionProcessor" / "input").iterdir())
    assert not (out / "JournalDownloader" / "output" / "50_2026.pdf").exists()   # deleted at the end
    assert ("update_job", 1, "SUCCEEDED") in fake_api.calls

    # secondary images (normally produced by pdf2image)
    img_out = out / "JournalDesignImageExtractor" / "output"
    img_out.mkdir(parents=True)
    for name in ["388262-001-FRONT_VIEW.png", "388262-001-PERSPECTIVE_VIEW.png", "388262-001-TOP_VIEW.jpg",
                 "388262-001-PERSPECTIVE_VIEW_2.png", "388263-001-ISOMETRIC_VIEW_1.png",
                 "388263-001-SIDE_VIEW_2.jpg", "999999-001-FRONT_VIEW.png"]:
        (img_out / name).write_bytes(PNG)
    s = secondary_images_sql.run(date, id_lookup=lambda nums: {"388262-001": 11, "388263-001": 12})
    assert s["metrics"]["primary_images"] == 2
    assert s["metrics"]["secondary_images"] == 4
    assert s["status"] == "PARTIAL_SUCCESS"            # 999999-001 is not in DESIGN_DETAIL
    sql = "\n".join(l for l in Path(s["metrics"]["sql_file"]).read_text().splitlines() if l.startswith("INSERT"))
    assert "'PERSPECTIVE_VIEW'" not in sql and "ISOMETRIC_VIEW_1" not in sql
    assert "'PERSPECTIVE_VIEW_2'" in sql
    assert len(list(img_out.iterdir())) == 7           # nothing deleted

    from journal_dagster.core.notifier import report_and_notify
    r = report_and_notify(date, send=False)
    assert r["overall"] == "PARTIAL_SUCCESS"
    assert "50/2026" in r["subject"]


def test_no_journal_today(fake_api):
    from journal_dagster.core.components import journal_downloader

    class Session:
        headers = {}

        def get(self, url, **kw):
            return Resp(text=JOURNAL_HTML)

    import journal_dagster.core.components.journal_downloader as jd
    jd.new_session = lambda: Session()
    s = journal_downloader.run("12/12/2026")
    assert s["status"] == "SKIPPED"


def test_windows_path():
    from journal_dagster.core.config import windows_path
    assert windows_path("/mnt/c/workarea/processing/a.png") == "c:\\workarea\\processing\\a.png"


def test_retry_on_timeout(monkeypatch):
    import requests
    from journal_dagster.core import http_utils
    monkeypatch.setattr(http_utils.time, "sleep", lambda s: None)
    calls = {"n": 0}

    def fn():
        calls["n"] += 1
        raise requests.Timeout("slow")
    with pytest.raises(requests.Timeout):
        http_utils.with_retries(fn, retries=10, what="x")
    assert calls["n"] == 11       # first attempt + 10 retries


def test_live_details_layout():
    from journal_dagster.core.design_details import parse_details
    d = parse_details(LIVE_DETAILS_HTML, "388262-001", "https://search.ipindia.gov.in/x", "388262-001.png")
    assert d["design_number_on_site"] == "388262-001"
    assert d["article_name"] == "JEWELLERY" and d["class"] == "11-01-JEWELLERY"
    assert d["journal_num"] == "49/2026" and d["journal_date"] == "2026-12-04T00:00:00"
    assert d["filing_date"] == "2023-06-13T00:00:00"
    assert d["applicants"] == [{"applicant_name": "Moon Limited", "applicant_address": "Venture House, London"}]
    assert d["priorities"] == [{"application_number": "6249718", "country_name": "U.K.",
                                "date_of_filing_conversion_country": "2022-12-14T00:00:00"}]
    assert d["missing_fields"] == []


def test_all_views_link_in_own_block(tmp_path):
    """Live layout: 'All Views' sits in the middle of its design's block, closer to the NEXT
    design number than to its own; one label wraps ('Design / number / Number'); one block
    continues on the next page."""
    from reportlab.lib.pagesizes import A4
    from reportlab.pdfgen import canvas
    from journal_dagster.core.journal_pdf import find_design_entries

    path = tmp_path / "j.pdf"
    c = canvas.Canvas(str(path), pagesize=A4)
    w, h = A4
    c.setFont("Helvetica", 10)
    c.drawString(200, h - 50, "REGISTRATION OF DESIGNS")

    def link(y, n):
        c.drawString(340, y, "All Views")
        c.linkURL(f"https://example.test/Gallery?fid=link{n}", (338, y - 3, 390, y + 10))

    c.drawString(36, h - 80, "Design Number"); c.drawString(220, h - 80, "388262-001")
    link(h - 290, 1)                                   # 210 below its number, 25 above the next
    c.drawString(36, h - 315, "Design Number"); c.drawString(220, h - 315, "419634")
    link(h - 450, 2)
    c.drawString(36, h - 480, "Design"); c.drawString(36, h - 492, "409098-001"); c.drawString(36, h - 504, "Number")
    link(h - 600, 3)
    c.drawString(36, h - 700, "Design Number"); c.drawString(220, h - 700, "426679-001")
    c.showPage()
    c.setFont("Helvetica", 10)
    link(h - 60, 4)                                    # rest of 426679-001's block on page 2
    c.drawString(36, h - 120, "Design Number"); c.drawString(220, h - 120, "443788-001")
    link(h - 200, 5)
    c.showPage(); c.save()

    got = {e.design_number: e.all_views_url.rsplit("=", 1)[1] for e in find_design_entries(path)}
    assert got == {"388262-001": "link1", "419634-001": "link2", "409098-001": "link3",
                   "426679-001": "link4", "443788-001": "link5"}
