# CARE wind turbine analysis

## Project overview

Build a reproducible, evidence-led analysis while learning the process from intake to communication. The repository README identifies CARE to Compare Wind Farm A as the current focus; confirm the analytical question and scope with the project owner before selecting an outcome or cleaning rules. No findings about turbine performance have been established yet.

## Data inventory — 2026-11-09

- `data/raw/care/CARE_To_Compare.zip`: supplied archive, approximately 5.1 GiB. Its provenance and integrity have not yet been independently verified.
- `data/raw/care/extracted/CARE_To_Compare/`: extracted collection, approximately 19 GiB. It contains a README in Markdown and text, and directories for Wind Farms A, B and C. Each farm has `event_info.csv`, `feature_description.csv` and a `datasets/` directory. Observed dataset file counts: A 22, B 15, C 58, total 95.
- The supplied README describes the CSVs as event-oriented time series, with one turbine per file, training and prediction sections, anonymised timestamps and identifiers, and nominal 10-minute sensor summaries. It reports 36 turbines and 89 years across the collection; these are source claims, not independently checked totals. It says Farm A comes from EDP open data, while B and C are offshore farms in Germany.
- Metadata and the inspected Farm A dataset header are semicolon-delimited. The source README uses `status_type`, whereas the inspected dataset header uses `status_type_id`; Farm A event metadata uses `asset`, while B and C use `asset_id`. Confirm actual schemas before joining.
- Feature descriptions include names, descriptions, units and flags, but some unit text contains the Unicode replacement character (for example `�C`), so the original symbols cannot be assumed recoverable from this copy. Other documentation may clarify them.
- Raw data and PDFs are ignored by `.gitignore`. Other local datasets and a DuckDB database exist; their relationship to CARE has not been established. An `.env` file exists and should not be shared.

## Assumptions and decisions

- Treat the archive and extracted files as source material and leave them unchanged. No verified backup or archive-to-extraction integrity comparison has yet been made.
- Start with Farm A as a proposed scope based on the repository README, subject to the owner's preference. Avoid treating event files as independent turbines or contiguous fleet history: overlap and selection remain to be checked.
- Anonymised timestamps do not establish real calendar dates; do not infer actual seasons or real-world dates without understanding the anonymisation.
- The provided README's labels, state definitions, and event descriptions are documentation to validate against the files, not proof of real-world failure causation or complete downtime.
- Ownership, acquisition source, licensing and permission to publish derived material are unconfirmed. Keep potentially sensitive source content out of public outputs until clarified.

## Analysis log

### 2026-11-09 — Intake

Inspected workspace structure, project README, supplied CARE README, farm metadata samples, and one Farm A CSV header. Counted dataset files. No sensor rows were profiled or changed; no cleaning or statistical conclusions have been made. Detected a documentation/schema naming mismatch and replacement characters in unit descriptions. Next: agree on a question and inspect Farm A's metadata and one event file read-only to establish the unit of observation, field meanings, time coverage and potential quality checks.

## Reproducing the intake

From the repository root, these commands read file names and documentation without modifying the data:

```sh
cat README.md
cat 'data/raw/care/extracted/CARE_To_Compare/README.md'
find 'data/raw/care/extracted/CARE_To_Compare/Wind Farm A/datasets' -type f | wc -l
head -n 8 'data/raw/care/extracted/CARE_To_Compare/Wind Farm A/feature_description.csv'
head -n 1 'data/raw/care/extracted/CARE_To_Compare/Wind Farm A/datasets/0.csv'
duckdb --version
```

The DuckDB CLI is available (observed version 2.0.0); Python 3.13.2 and pandas are installed, but the inspected Python environment has no DuckDB module. Environment dependencies are not yet pinned, so this is an intake record rather than a complete reproducible analysis environment.

## Open questions

1. What practical or learning question and intended audience should drive the first analysis? Is Farm A the desired starting scope?
2. Where did this archive come from, and what licence, access or publication restrictions apply? Is additional source documentation available?
3. How were timestamps anonymised, events selected and labels defined? Can files overlap for the same turbine, and do the event records describe complete operating history?
4. What do ambiguous fields and damaged unit symbols mean, and what are the time zone and timestamp conventions? Are there data collection or sensor calibration notes?
5. Has the archive been preserved elsewhere, and can its contents and extracted files be verified against a trusted checksum or original source?

### 2026-11-09 — Structure inspection lesson

Introduced DuckDB's `read_csv`, `DESCRIBE`, and small row samples for inspecting Farm A event 0 and its metadata. Verified that `DESCRIBE` runs on `0.csv` with the local CLI; DuckDB infers types, which remain provisional. The proposed queries read the CSV files directly and do not clean or alter them. Profiling and cross-file schema comparisons remain future work.
