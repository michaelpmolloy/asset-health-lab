-- 00_setup_views.sql
-- Creates the Farm A views over the raw CARE CSVs. Safe to re-run.
-- Run from the repo root: duckdb data/ew.duckdb -f projects/early-warning/sql/00_setup_views.sql
CREATE OR REPLACE VIEW farm_a AS SELECT * FROM read_csv('data/raw/care/extracted/CARE_To_Compare/Wind Farm A/datasets/*.csv', (union_by_name = true), (filename = true));
CREATE OR REPLACE VIEW farm_a_events AS SELECT * FROM read_csv('data/raw/care/extracted/CARE_To_Compare/Wind Farm A/event_info.csv');
CREATE OR REPLACE VIEW farm_a_features AS SELECT * FROM read_csv('data/raw/care/extracted/CARE_To_Compare/Wind Farm A/feature_description.csv');
