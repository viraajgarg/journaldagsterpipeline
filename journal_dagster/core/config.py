"""Configuration, run date and folder layout shared by every component."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import date, datetime
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

# journal_dagster/core/config.py -> project folder (C:\workarea\design\journaldagsterpipeline)
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
CONFIG_FILE = Path(os.environ.get("JOURNAL_PIPELINE_CONFIG", PROJECT_ROOT / "config" / "pipeline_config.yaml"))



def _load_dotenv(path: Path) -> None:
    """Minimal .env reader (KEY=value lines); real environment variables win."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_dotenv(PROJECT_ROOT / ".env")

COMPONENTS = (
    "JournalDownloader",
    "JournalRenewalsExtractor",
    "JournalDesignsExtractor",
    "JournalDesignPDFDownloader",
    "JournalDesignImageExtractor",
    "JournalIngestionProcessor",
    "DesignSecondaryImagesSQLGenerator",
)


@lru_cache(maxsize=1)
def settings() -> dict:
    with open(CONFIG_FILE, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def local_path(p: str | Path) -> Path:
    """Map a Windows path from the config to this OS.

    On Windows (where Dagster runs) it is used as is. On Linux/WSL
    "c:/workarea/x" becomes "/mnt/c/workarea/x".
    """
    s = str(p).replace("\\", "/")
    if os.name != "nt":
        m = re.match(r"^([A-Za-z]):/(.*)$", s)
        if m:
            s = f"/mnt/{m.group(1).lower()}/{m.group(2)}"
    return Path(s)


def windows_path(p: str | Path) -> str:
    """The reverse of local_path, for values written into SQL: '/mnt/c/x/y' -> 'c:\\x\\y'."""
    s = str(p)
    m = re.match(r"^/mnt/([a-zA-Z])/(.*)$", s.replace("\\", "/"))
    if m:
        return f"{m.group(1)}:\\" + m.group(2).replace("/", "\\")
    return s


def tz() -> ZoneInfo:
    return ZoneInfo(settings().get("timezone", "Asia/Kolkata"))


def today_ist() -> date:
    return datetime.now(tz()).date()


def parse_run_date(value: str | date | datetime | None) -> date:
    """Accepts None (today in IST), a date, or 'dd/MM/yyyy', 'dd-MM-yyyy', 'yyyy-MM-dd'."""
    if value is None or value == "":
        return today_ist()
    if isinstance(value, datetime):
        return value.astimezone(tz()).date() if value.tzinfo else value.date()
    if isinstance(value, date):
        return value
    for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(value.strip(), fmt).date()
        except ValueError:
            pass
    raise ValueError(f"Unrecognised run date {value!r}")


@dataclass(frozen=True)
class RunContext:
    run_date: date

    @property
    def folder_name(self) -> str:           # dd-MM-yyyy
        return self.run_date.strftime("%d-%m-%Y")

    @property
    def publication_text(self) -> str:      # dd/MM/yyyy as shown on the journal page
        return self.run_date.strftime("%d/%m/%Y")

    @property
    def root(self) -> Path:
        return local_path(settings()["paths"]["processing_root"]) / self.folder_name

    def dir(self, component: str, sub: str = "output", *more: str) -> Path:
        d = self.root / component / sub
        for m in more:
            d = d / m
        d.mkdir(parents=True, exist_ok=True)
        return d

    @property
    def status_dir(self) -> Path:
        d = self.root / "_status"
        d.mkdir(parents=True, exist_ok=True)
        return d

    def journal_pdf(self) -> Path | None:
        """The finished {JournalNo}.pdf written by JournalDownloader (never a .tmp)."""
        out = self.root / "JournalDownloader" / "output"
        if not out.is_dir():
            return None
        pdfs = sorted(p for p in out.glob("*.pdf") if p.is_file())
        return pdfs[0] if pdfs else None

    def journal_no(self) -> str | None:
        """'50/2026' from the downloaded 50_2026.pdf, or from the run state."""
        state = self.read_state()
        if state.get("journal_no"):
            return state["journal_no"]
        pdf = self.journal_pdf()
        return pdf.stem.replace("_", "/") if pdf else None

    # small JSON file shared between components of one run
    def read_state(self) -> dict:
        import json
        f = self.root / "_status" / "run_state.json"
        return json.loads(f.read_text(encoding="utf-8")) if f.exists() else {}

    def write_state(self, **values) -> None:
        import json
        state = self.read_state()
        state.update(values)
        (self.status_dir / "run_state.json").write_text(json.dumps(state, indent=2), encoding="utf-8")


def run_context(run_date=None) -> RunContext:
    return RunContext(parse_run_date(run_date))


def log_dir() -> Path:
    d = local_path(settings()["paths"]["log_dir"])
    d.mkdir(parents=True, exist_ok=True)
    return d


def normalise_design_number(value: str) -> str:
    """'388262' -> '388262-001'; values that already contain '-' are kept (trimmed)."""
    v = re.sub(r"\s+", "", str(value))
    return v if "-" in v else f"{v}-001"
