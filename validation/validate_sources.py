# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx>=0.27", "duckdb>=1.1", "py7zr>=0.21"]
# ///
"""Validate every Asset Health Lab data source before anything depends on it.

Usage (from the asset-health-lab repo, VPN off):
    uv run validation/validate_sources.py --quick   # links and file sizes only (~1 min)
    uv run validation/validate_sources.py           # download, check structure, load samples
    uv run validation/validate_sources.py --only metropt scania

Each source gets PASS / WARN / FAIL with reasons. Results are written to
data/raw/_validation/results.md (paste into 02 Decisions) and results.json.
Downloads resume if interrupted; re-running skips files that are already complete.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import statistics
import sys
import time
import zipfile
from dataclasses import dataclass, field
from datetime import datetime
from itertools import pairwise
from pathlib import Path

import duckdb
import httpx

RAW = Path("data/raw")
OUT = RAW / "_validation"
SAMPLES = OUT / "samples"
GIB = 1024**3
MIB = 1024**2
CHUNK = 1024**2  # write every 1 MiB, so a dropped connection loses little

SCANIA_BASE = "https://api.researchdata.se/dataset/2024-34/3/file/data/"

SOURCES = {
    "care": {
        "title": "CARE to Compare v6 (wind turbine SCADA)",
        "url": "https://zenodo.org/records/15846963/files/CARE_To_Compare.zip?download=1",
        "file": RAW / "care" / "CARE_To_Compare.zip",
        "size": (5.0e9, 6.2e9),
        "md5": "2547b58c21ac8c242d13232860cf500c",
        "licence": "CC BY-SA 4.0",
    },
    "metropt": {
        "title": "MetroPT-3 (metro air compressor)",
        "url": "https://archive.ics.uci.edu/static/public/791/metropt+3+dataset.zip",
        "file": RAW / "metropt" / "metropt3.zip",
        "size": (150 * MIB, 260 * MIB),
        "licence": "CC BY 4.0",
    },
    "scania": {
        "title": "SCANIA Component X v3 (truck fleet)",
        "url": SCANIA_BASE + "train_tte.csv",
        "file": RAW / "scania" / "train_tte.csv",
        "size": (250_000, 450_000),
        "licence": "CC BY 4.0",
    },
    "ims": {
        "title": "NASA IMS bearings (run to failure)",
        "url": "https://phm-datasets.s3.amazonaws.com/NASA/4.+Bearings.zip",
        "file": RAW / "ims" / "4_Bearings.zip",
        "size": (100 * MIB, 20 * GIB),
        "licence": "US Government work",
    },
    "xjtu": {
        "title": "XJTU-SY bearings (manual download)",
        "url": "https://github.com/WangBiaoXJTU/xjtu-sy-bearing-datasets",
        "file": None,
        "size": None,
        "licence": "Not stated; cite the 2020 IEEE Trans. Reliability paper",
    },
}

SCANIA_SMALL = [
    "train_tte.csv",
    "train_specifications.csv",
    "validation_labels.csv",
    "validation_specifications.csv",
]
SCANIA_READOUTS = "train_operational_readouts.csv"
SCANIA_READOUTS_SIZE = (1.0 * GIB, 1.3 * GIB)

METROPT_COLUMNS = [
    "TP2", "TP3", "H1", "DV_pressure", "Reservoirs", "Oil_temperature", "Motor_current",
    "COMP", "DV_eletric", "Towers", "MPG", "LPS", "Pressure_switch", "Oil_level",
    "Caudal_impulses",
]  # fmt: skip
METROPT_FAILURE_DAYS = ["2020-04-18", "2020-05-29", "2020-06-05", "2020-07-15"]
CARE_EXPECTED_DATASETS = {"a": 22, "b": 15, "c": 58}


@dataclass
class Result:
    key: str
    title: str
    status: str = "PASS"
    notes: list[str] = field(default_factory=list)

    def ok(self, msg: str) -> None:
        self.notes.append(f"ok: {msg}")

    def warn(self, msg: str) -> None:
        self.notes.append(f"WARN: {msg}")
        if self.status == "PASS":
            self.status = "WARN"

    def fail(self, msg: str) -> None:
        self.notes.append(f"FAIL: {msg}")
        self.status = "FAIL"


# ---------------------------------------------------------------- HTTP helpers


def client() -> httpx.Client:
    return httpx.Client(
        follow_redirects=True,
        timeout=httpx.Timeout(120, connect=30),
        headers={"User-Agent": "asset-health-lab-validator/1.0"},
    )


def probe(url: str) -> tuple[int, int | None, bool]:
    """Ask for one byte. Returns (status, total size, server supports ranges)."""
    with client() as c, c.stream("GET", url, headers={"Range": "bytes=0-0"}) as r:
        total = None
        length = r.headers.get("content-range", "").rsplit("/", 1)[-1]
        if r.status_code == 206 and length.isdigit():
            total = int(length)
        elif r.status_code != 206 and r.headers.get("content-length", "").isdigit():
            total = int(r.headers["content-length"])
        return r.status_code, total, r.status_code == 206


def fmt_size(n: float | None) -> str:
    if n is None:
        return "unknown size"
    if n >= GIB:
        return f"{n / GIB:.2f} GiB"
    return f"{n / MIB:.1f} MiB" if n >= MIB else f"{n / 1024:.0f} KiB"


def download(url: str, dest: Path, expected_total: int | None, attempts: int = 30) -> None:
    """Streamed download to dest (via dest.part). Retries dropped connections and
    resumes from where it stopped when the server supports ranges."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and (expected_total is None or dest.stat().st_size == expected_total):
        print(f"   already downloaded: {dest}")
        return
    part = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, attempts + 1):
        have = part.stat().st_size if part.exists() else 0
        if expected_total and have == expected_total:
            break
        try:
            _download_once(url, part, have, expected_total)
            break
        except httpx.TransportError as e:
            now = part.stat().st_size if part.exists() else 0
            if attempt == attempts:
                raise
            wait = min(60, 5 * attempt)
            print(
                f"   connection dropped at {fmt_size(now)} ({type(e).__name__}); "
                f"resuming in {wait} s (attempt {attempt + 1} of {attempts})",
                flush=True,
            )
            time.sleep(wait)
    if expected_total and part.stat().st_size != expected_total:
        raise RuntimeError(
            f"incomplete download: {fmt_size(part.stat().st_size)} of {fmt_size(expected_total)}"
        )
    part.rename(dest)


def _download_once(url: str, part: Path, have: int, expected_total: int | None) -> None:
    headers = {"Range": f"bytes={have}-"} if have else {}
    with client() as c, c.stream("GET", url, headers=headers) as r:
        if have and r.status_code != 206:
            have = 0  # server ignored the range: start again from zero
        r.raise_for_status()
        total = expected_total or (have + int(r.headers.get("content-length", 0))) or None
        done, last = have, time.monotonic()
        with part.open("ab" if have else "wb") as f:
            for chunk in r.iter_bytes(CHUNK):
                f.write(chunk)
                done += len(chunk)
                if time.monotonic() - last > 30:
                    pct = f"{100 * done / total:.0f}%" if total else ""
                    print(f"   {fmt_size(done)} {pct}", flush=True)
                    last = time.monotonic()


def head_bytes(url: str, n: int) -> bytes:
    with client() as c:
        r = c.get(url, headers={"Range": f"bytes=0-{n - 1}"})
        r.raise_for_status()
        return r.content[:n]


def md5sum(path: Path) -> str:
    h = hashlib.md5()  # matches Zenodo's published checksum
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(16 * MIB), b""):
            h.update(chunk)
    return h.hexdigest()


LINK_FAILED = -1


def check_link(res: Result, url: str, size: tuple[float, float] | None) -> int | None:
    """Returns the size in bytes, None if the server doesn't say, or LINK_FAILED."""
    try:
        status, total, ranges = probe(url)
    except httpx.HTTPError as e:
        res.fail(f"link unreachable: {type(e).__name__}: {e}")
        return LINK_FAILED
    if status >= 400:
        res.fail(f"HTTP {status} from {url}")
        return LINK_FAILED
    res.ok(f"link works (HTTP {status}), {fmt_size(total)}, resumable={ranges}")
    if size and total and not size[0] <= total <= size[1]:
        res.warn(f"size {fmt_size(total)} outside expected {fmt_size(size[0])}–{fmt_size(size[1])}")
    return total


# ---------------------------------------------------------------- DuckDB helpers


def con() -> duckdb.DuckDBPyConnection:
    return duckdb.connect()


def csv_profile(path: Path) -> tuple[int, list[str]]:
    c = con()
    rel = c.read_csv(str(path), sample_size=-1)
    return c.sql(f"SELECT count(*) FROM read_csv('{path}', sample_size=-1)").fetchall()[0][
        0
    ], rel.columns


def interval_stats(path: Path, ts_col: str) -> tuple[str, str, float, float]:
    """min, max, median gap (s), share of the median gap among all gaps."""
    q = f"""
        WITH t AS (SELECT CAST("{ts_col}" AS TIMESTAMP) AS ts
                   FROM read_csv('{path}', sample_size=-1)),
             g AS (SELECT epoch(ts - lag(ts) OVER (ORDER BY ts)) AS gap FROM t)
        SELECT (SELECT min(ts) FROM t)::VARCHAR, (SELECT max(ts) FROM t)::VARCHAR,
               median(gap), avg(CASE WHEN gap = (SELECT median(gap) FROM g) THEN 1 ELSE 0 END)
        FROM g WHERE gap IS NOT NULL
    """
    return con().sql(q).fetchall()[0]


# ---------------------------------------------------------------- source checks


def check_care(res: Result, quick: bool) -> None:
    src = SOURCES["care"]
    total = check_link(res, src["url"], src["size"])
    if quick or total == LINK_FAILED:
        return
    download(src["url"], src["file"], total)
    digest = md5sum(src["file"])
    if digest == src["md5"]:
        res.ok("md5 matches Zenodo")
    else:
        src["file"].unlink()
        res.fail(
            f"md5 {digest} != published {src['md5']}; deleted the file, re-run to download again"
        )
        return
    z = zipfile.ZipFile(src["file"])
    names = [n for n in z.namelist() if n.lower().endswith(".csv")]
    farms: dict[str, list[str]] = {}
    for n in names:
        m = re.search(r"wind[\s_]*farm[\s_]*([abc])", n, re.I)
        if m:
            farms.setdefault(m.group(1).lower(), []).append(n)
    if not farms:
        res.fail(f"no 'Wind Farm A/B/C' folders found; first entries: {z.namelist()[:8]}")
        return
    for farm, expected in CARE_EXPECTED_DATASETS.items():
        files = farms.get(farm, [])
        meta = [f for f in files if re.search(r"event|feature|description", f, re.I)]
        data = [f for f in files if f not in meta]
        meta_names = [Path(m).name for m in meta]
        msg = (
            f"Farm {farm.upper()}: {len(data)} dataset CSVs "
            f"(expected {expected}), meta: {meta_names}"
        )
        (res.ok if len(data) == expected else res.warn)(msg)
    a = farms.get("a", [])
    pick = sorted(f for f in a if not re.search(r"event|feature|description", f, re.I))
    meta = [f for f in a if re.search(r"event|feature|description", f, re.I)]
    if not pick:
        res.fail("Farm A has no dataset CSVs")
        return
    sample_dir = SAMPLES / "care"
    sample_dir.mkdir(parents=True, exist_ok=True)
    extracted = []
    for member in [pick[0], *meta]:
        target = sample_dir / Path(member).name
        with z.open(member) as fsrc, target.open("wb") as fdst:
            shutil.copyfileobj(fsrc, fdst)
        extracted.append(target)
    rows, cols = csv_profile(extracted[0])
    res.ok(f"Farm A sample {extracted[0].name}: {rows:,} rows × {len(cols)} columns")
    ts = next((c for c in cols if "time" in c.lower()), None)
    status_col = next((c for c in cols if "status" in c.lower()), None)
    if ts:
        lo, hi, gap, share = interval_stats(extracted[0], ts)
        msg = f"time range {lo} → {hi}; median gap {gap:.0f} s ({share:.0%} of gaps)"
        (res.ok if abs(gap - 600) < 1 else res.warn)(msg + " (expected 600 s)")
    else:
        res.warn(f"no timestamp column found in {cols[:6]}")
    (res.ok if status_col else res.warn)(f"status column: {status_col}")
    for m in extracted[1:]:
        r, c = csv_profile(m)
        res.ok(f"{m.name}: {r} rows, columns {c[:8]}")


def check_metropt(res: Result, quick: bool) -> None:
    src = SOURCES["metropt"]
    total = check_link(res, src["url"], src["size"])
    if quick or total == LINK_FAILED:
        return
    download(src["url"], src["file"], total)
    z = zipfile.ZipFile(src["file"])
    csvs = [n for n in z.namelist() if n.lower().endswith(".csv")]
    if not csvs:
        res.fail(f"no CSV in zip: {z.namelist()}")
        return
    target = SAMPLES / "metropt" / "metropt3.csv"
    target.parent.mkdir(parents=True, exist_ok=True)
    with z.open(csvs[0]) as fsrc, target.open("wb") as fdst:
        shutil.copyfileobj(fsrc, fdst)
    rows, cols = csv_profile(target)
    (res.ok if rows == 1_516_948 else res.warn)(f"{rows:,} rows (UCI says 1,516,948)")
    norm = {re.sub(r"[\s_]", "", c).lower(): c for c in cols}
    missing = [c for c in METROPT_COLUMNS if re.sub(r"[\s_]", "", c).lower() not in norm]
    (res.warn if missing else res.ok)(
        f"signals missing: {missing}" if missing else "all 15 signals present"
    )
    ts = next((c for c in cols if "time" in c.lower()), None)
    if not ts:
        res.fail(f"no timestamp column in {cols}")
        return
    lo, hi, gap, share = interval_stats(target, ts)
    res.ok(f"time range {lo} → {hi}")
    res.ok(f"median gap {gap:.1f} s ({share:.0%} of gaps) → settles the 1 Hz vs 0.1 Hz question")
    c = con()
    for day in METROPT_FAILURE_DAYS:
        n = c.sql(
            f"""SELECT count(*) FROM read_csv('{target}', sample_size=-1)
                WHERE CAST("{ts}" AS DATE) = DATE '{day}'"""
        ).fetchall()[0][0]
        (res.ok if n else res.warn)(f"rows on failure day {day}: {n:,}")


def check_scania(res: Result, quick: bool) -> None:
    for name in [*SCANIA_SMALL, SCANIA_READOUTS]:
        size = SCANIA_READOUTS_SIZE if name == SCANIA_READOUTS else None
        sub = Result("scania", name)
        total = check_link(sub, SCANIA_BASE + name, size)
        res.notes.extend(f"{name}: {n}" for n in sub.notes)
        if sub.status == "FAIL":
            res.status = "FAIL"
        elif sub.status == "WARN" and res.status == "PASS":
            res.status = "WARN"
        if quick or total == LINK_FAILED or name == SCANIA_READOUTS:
            continue
        download(SCANIA_BASE + name, RAW / "scania" / name, total)
    if quick or res.status == "FAIL":
        return
    tte = RAW / "scania" / "train_tte.csv"
    c = con()
    n, repairs = c.sql(f"SELECT count(*), sum(in_study_repair) FROM read_csv('{tte}')").fetchall()[
        0
    ]
    (res.ok if (n, repairs) == (23550, 2272) else res.warn)(
        f"train_tte: {n:,} vehicles, {repairs:,} repairs (paper: 23,550 and 2,272)"
    )
    # The readouts file is 1.1 GiB: check its structure from the first 30 MB only.
    blob = head_bytes(SCANIA_BASE + SCANIA_READOUTS, 30 * MIB)
    sample = SAMPLES / "scania" / "train_readouts_head.csv"
    sample.parent.mkdir(parents=True, exist_ok=True)
    sample.write_bytes(blob[: blob.rfind(b"\n") + 1])
    rows, cols = csv_profile(sample)
    hist = [col for col in cols if re.fullmatch(r"\d+_\d+", col)]
    res.ok(f"readouts head: {rows:,} rows × {len(cols)} columns; {len(hist)} variable/bin columns")
    for need in ("vehicle_id", "time_step"):
        (res.ok if need in cols else res.fail)(f"readouts column '{need}' present")
    res.ok("full readouts file not downloaded here; P8 downloads it (or the 1.54 GiB zip)")


def check_ims(res: Result, quick: bool) -> None:
    src = SOURCES["ims"]
    total = check_link(res, src["url"], src["size"])
    if quick or total == LINK_FAILED:
        return
    download(src["url"], src["file"], total)
    z = zipfile.ZipFile(src["file"])
    members = z.namelist()
    res.ok(f"zip holds {len(members)} entries, e.g. {members[:5]}")
    nested = [m for m in members if m.lower().endswith((".7z", ".rar", ".zip"))]
    root = RAW / "ims" / "extracted"
    if nested:
        msg = f"nested archives {nested}"
        if root.exists():
            res.ok(msg + " (extracted copy found)")
        else:
            res.warn(msg + ": extract them (see below) and re-run")
        for m in nested:
            if m.lower().endswith(".7z"):
                import py7zr

                tmp = RAW / "ims" / Path(m).name
                if not tmp.exists():
                    with z.open(m) as fsrc, tmp.open("wb") as fdst:
                        shutil.copyfileobj(fsrc, fdst)
                with py7zr.SevenZipFile(tmp) as sz:
                    inner = sz.getnames()
                res.ok(f"{Path(m).name} contains {inner[:8]}")
        res.notes.append(
            "how: `7zz x IMS.7z -orar`, then `unar -o extracted rar/<test>.rar` for each "
            "test (`brew install unar`; 7-Zip can't open 3rd_test.rar)"
        )
    if not root.exists():
        res.warn(f"no extracted data yet in {root}")
        return
    snapshot = re.compile(r"\d{4}\.\d{2}\.\d{2}\.\d{2}\.\d{2}\.\d{2}$")
    tests: dict[Path, list[Path]] = {}
    for p in root.rglob("*"):
        if p.is_file() and snapshot.search(p.name):
            tests.setdefault(p.parent, []).append(p)
    if not tests:
        res.fail(f"no snapshot files (YYYY.MM.DD.hh.mm.ss) under {root}")
        return
    for folder, files in sorted(tests.items()):
        files.sort()
        stamps = [datetime.strptime(f.name, "%Y.%m.%d.%H.%M.%S") for f in files]
        gaps = [(b - a).total_seconds() / 60 for a, b in pairwise(stamps)]
        label = folder.relative_to(root).as_posix()
        size, rows, cols = snapshot_shape(files[0])
        empty = sum(1 for f in files if f.stat().st_size == 0)
        res.ok(
            f"{label}: {len(files):,} snapshots, {stamps[0]} → {stamps[-1]}, "
            f"median gap {statistics.median(gaps):.0f} min; first file {size:,} bytes, "
            f"{rows:,} rows × {cols} channels"
        )
        if empty:
            res.fail(f"{label}: {empty:,} empty files (extraction failed; re-extract this test)")
        elif rows != 20480:
            res.warn(f"{label}: expected 20,480 samples per snapshot")


def snapshot_shape(path: Path) -> tuple[int, int, int]:
    """(bytes, rows, values per row) for one IMS snapshot, read with plain Python:
    whitespace-separated numbers, no header."""
    size = path.stat().st_size
    rows, cols = 0, 0
    with path.open() as f:
        for line in f:
            parts = line.split()
            if parts:
                rows += 1
                cols = cols or len(parts)
    return size, rows, cols


def check_xjtu(res: Result, quick: bool) -> None:
    try:
        status, _, _ = probe(SOURCES["xjtu"]["url"])
        (res.ok if status < 400 else res.fail)(f"GitHub page HTTP {status}")
    except httpx.HTTPError as e:
        res.fail(f"GitHub page unreachable: {e}")
    res.notes.append(
        "download is manual (Google Drive / Dropbox / MEGA links in the README); "
        "unpack into data/raw/xjtu_sy/ and re-run"
    )
    root = RAW / "xjtu_sy"
    if quick:
        return
    if not root.exists():
        res.warn(f"not downloaded yet ({root} missing) — only needed if IMS fails")
        return
    bearings = sorted({p.parent for p in root.rglob("*.csv")})
    if not bearings:
        res.fail(f"no CSV files under {root}")
        return
    res.ok(f"{len(bearings)} bearing folders (expected 15): {[b.name for b in bearings][:15]}")
    first = sorted(bearings[0].glob("*.csv"), key=lambda p: int(re.sub(r"\D", "", p.stem) or 0))
    rows, cols = csv_profile(first[0])
    msg = f"{bearings[0].name}/{first[0].name}: {rows:,} rows × {len(cols)} columns {cols}"
    (res.ok if rows == 32768 and len(cols) == 2 else res.warn)(msg + " (expected 32,768 × 2)")
    res.ok(f"{bearings[0].name}: {len(first)} snapshots (one per minute)")


CHECKS = {
    "care": check_care,
    "metropt": check_metropt,
    "scania": check_scania,
    "ims": check_ims,
    "xjtu": check_xjtu,
}


# ---------------------------------------------------------------- main


def gate(results: dict[str, Result]) -> tuple[bool, str]:
    ok = {k: r.status != "FAIL" for k, r in results.items()}
    # A bearing dataset only counts once its extracted files have been checked (PASS).
    bearings = any(results[k].status == "PASS" for k in ("ims", "xjtu") if k in results)
    passed = all(ok.get(k, False) for k in ("care", "metropt", "scania")) and bearings
    why = (
        "(still to do by hand: the Databricks Free Edition smoke test)"
        if passed
        else "needs CARE, MetroPT-3, SCANIA and one bearing dataset checked after extraction"
    )
    return passed, why


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--quick", action="store_true", help="links and sizes only, no downloads")
    ap.add_argument("--only", nargs="+", choices=list(CHECKS), help="check only these sources")
    args = ap.parse_args()
    keys = args.only or list(CHECKS)

    OUT.mkdir(parents=True, exist_ok=True)
    if not args.quick:
        free = shutil.disk_usage(RAW).free
        print(f"Free disk: {fmt_size(free)} (full run needs about 10 GiB)")
        if free < 10 * GIB:
            sys.exit("Not enough free disk space for the full run. Use --quick or --only.")

    results: dict[str, Result] = {}
    for key in keys:
        res = Result(key, SOURCES[key]["title"])
        print(f"\n== {res.title}")
        try:
            CHECKS[key](res, args.quick)
        except Exception as e:  # noqa: BLE001 - report any failure as a FAIL, keep going
            res.fail(f"{type(e).__name__}: {e}")
        for n in res.notes:
            print(f"   {n}")
        print(f"   -> {res.status}")
        results[key] = res

    mode = "quick (links only)" if args.quick else "full"
    lines = [
        f"## Data source validation — {datetime.now():%Y-%m-%d %H:%M} ({mode})",
        "",
        "| Source | Licence | Result | Key findings |",
        "|---|---|---|---|",
    ]
    for key, r in results.items():
        found = "<br>".join(n for n in r.notes if not n.startswith("how:"))[:900]
        lines.append(f"| {r.title} | {SOURCES[key]['licence']} | **{r.status}** | {found} |")
    if not args.quick and set(keys) == set(CHECKS):
        passed, why = gate(results)
        lines += ["", f"**Gate: {'PASSED' if passed else 'NOT PASSED'}** {why}"]
    (OUT / "results.md").write_text("\n".join(lines) + "\n")
    (OUT / "results.json").write_text(
        json.dumps(
            {k: {"status": r.status, "notes": r.notes} for k, r in results.items()},
            indent=2,
        )
    )
    print(f"\nSummary written to {OUT / 'results.md'}")
    print("\n".join(lines[-2:]) if not args.quick else "")


if __name__ == "__main__":
    main()
