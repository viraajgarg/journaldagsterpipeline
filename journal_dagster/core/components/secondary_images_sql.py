"""7. DesignSecondaryImagesSQLGenerator

Reads JournalDesignImageExtractor/output. Secondary images are named
XXXXXX-0XX-{VIEW}.png|jpg; their first 10 characters are DESIGN_NUM_ID in designs."DESIGN_DETAIL"
(the primary image of that design is already in its "IMAGE" column). For each design the "ID" is
read from DESIGN_DETAIL (SELECT only) and one INSERT per secondary image is written to
DesignSecondaryImagesSQLGenerator/output/{JournalNo}_secondary_images.sql.

Views PERSPECTIVE_VIEW_1, PERSPECTIVE_VIEW, ISOMETRIC_VIEW and ISOMETRIC_VIEW_1 are excluded
(configurable). No image is deleted or moved and nothing is inserted: the SQL is only written,
then the number of primary and secondary images is reported.
"""
from __future__ import annotations

import os
import re
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from ..config import run_context, settings, windows_path
from ..tracking import ComponentRun, NothingToProcess

COMPONENT = "DesignSecondaryImagesSQLGenerator"
SOURCE = "JournalDesignImageExtractor"
SECONDARY = re.compile(r"^(\d{6}-0\d{2})-([A-Z0-9_]+)\.(png|jpg)$", re.I)


def sql_literal(value) -> str:
    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def insert_sql(design_id: int, image: str, view: str) -> str:
    return ('INSERT INTO designs."IMAGES"("DESIGN_ID", "IMAGE", "IMAGE_VIEW", "CREATED_DATE", '
            '"UPDATED_DATE", "VERSION", "CREATED_BY", "UPDATED_BY", active) VALUES ('
            f"{int(design_id)}, {sql_literal(image)}, {sql_literal(view)}, CURRENT_DATE, NULL, 1, "
            "NULL, NULL, 'Y');")


def collect_secondary(folder: Path, exclude: set[str]) -> tuple[dict[str, list[tuple[str, str]]], list[str], list[str]]:
    """{design_num_id: [(file name, VIEW)]}, excluded file names, names that do not match the pattern."""
    by_design: dict[str, list[tuple[str, str]]] = defaultdict(list)
    excluded, other = [], []
    for p in sorted(folder.iterdir()):
        if not p.is_file():
            continue
        m = SECONDARY.match(p.name)
        if not m:
            other.append(p.name)
            continue
        design, view = m.group(1), m.group(2).upper()
        if view in exclude:
            excluded.append(p.name)
            continue
        by_design[design].append((p.name, view))
    return by_design, excluded, other


def lookup_design_ids(design_nums: list[str]) -> dict[str, int]:
    """SELECT "DESIGN_NUM_ID", "ID" FROM designs."DESIGN_DETAIL" (read-only)."""
    import psycopg

    url = os.environ.get("DATABASE_URL") or settings()["database"]["url"]
    url = re.sub(r"^postgresql\+\w+://", "postgresql://", url)
    out: dict[str, int] = {}
    with psycopg.connect(url) as conn:
        conn.read_only = True
        with conn.cursor() as cur:
            cur.execute('SELECT "DESIGN_NUM_ID", "ID" FROM designs."DESIGN_DETAIL" '
                        'WHERE "DESIGN_NUM_ID" = ANY(%s)', (design_nums,))
            for num, design_id in cur.fetchall():
                out[num] = design_id
    return out


def run(run_date=None, id_lookup=None) -> dict:
    ctx = run_context(run_date)
    cfg = settings()["secondary_images"]
    exclude = {v.upper() for v in cfg.get("exclude_views", [])}
    with ComponentRun(COMPONENT, ctx, journal_no=ctx.journal_no()) as tracker:
        log = tracker.log
        src = ctx.root / SOURCE / "output"
        if not src.is_dir():
            raise NothingToProcess(f"{src} does not exist")
        by_design, excluded, other = collect_secondary(src, exclude)
        if not by_design:
            raise NothingToProcess("no secondary images in JournalDesignImageExtractor/output")
        ids = (id_lookup or lookup_design_ids)(sorted(by_design))

        root = cfg.get("image_root") or ""
        statements: list[str] = []
        primary = 0
        for design in sorted(by_design):
            if design not in ids:
                tracker.fail(design, f"not in DESIGN_DETAIL; {len(by_design[design])} secondary image(s) skipped")
                continue
            primary += 1
            for name, view in by_design[design]:
                image = f"{root}{name}" if root else windows_path(src / name)
                statements.append(insert_sql(ids[design], image, view))
            tracker.ok(design)

        out_dir = ctx.dir(COMPONENT)
        stem = (ctx.journal_no() or ctx.folder_name).replace("/", "_")
        target = out_dir / f"{stem}_secondary_images.sql"
        header = [f"-- {COMPONENT}: journal {ctx.journal_no()}, run {ctx.folder_name}",
                  f"-- generated {datetime.now():%Y-%m-%d %H:%M:%S}",
                  f"-- primary images (designs): {primary}, secondary images (rows): {len(statements)}",
                  f"-- excluded views: {', '.join(sorted(exclude))}"]
        tmp = target.with_name(target.name + ".tmp")
        tmp.write_text("\n".join(header + statements) + "\n", encoding="utf-8")
        tmp.replace(target)

        tracker.metric("primary_images", primary)
        tracker.metric("secondary_images", len(statements))
        tracker.metric("excluded_images", len(excluded))
        tracker.metric("unmatched_files", len(other))
        tracker.metric("sql_file", str(target))
        log.info("PRIMARY images: %d | SECONDARY images: %d | excluded views: %d | SQL: %s",
                 primary, len(statements), len(excluded), target)
    return tracker.summary()
