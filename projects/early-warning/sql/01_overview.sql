-- 01_overview.sql
-- Profiling the datasets and interogating dtaa quality






-- What dataset is this?




-- GOAL OF 01: one summary table with ONE ROW PER DATASET (22 rows for Farm A).
-- Each question below adds one column to that table. Build them up one at a time.

-- Q1. Which dataset is this?
--     Give each row a short, readable label that identifies one of the 22 dataset files
--     (e.g. its number, not the full file path). Sort the output by it.
--     Check: exactly 22 rows, no duplicates.

My notes
-- This query shows that each row has a column at the end to show which file the data came from.
-- If you were to split out the file based on this column each dataset would represent one event to be predicted using the sensopr data
-- This even could either be normal running of the turbine or an anomily


SELECT DISTINCT(filename)
FROM farm_a;





-- Q2. Which turbine does each dataset belong to?
--     Each dataset comes from a single turbine. Show that turbine's ID next to the dataset.
--     Check: is there exactly one turbine per dataset? How many distinct turbines appear
--     across all 22 (the README says 5)?

SELECT DISTINCT filename, asset_id
FROM farm_a;

-- Q3. How many rows (10-minute readings) does each dataset contain?
--     Check: do the counts vary much between datasets? Which is smallest and largest?


SELECT COUNT(*) AS num_rows, filename
FROM farm_a
GROUP BY filename
ORDER BY num_rows DESC;






-- Q4. When does each dataset start?
--     The earliest timestamp in that dataset.

SELECT MIN(time_stamp) as start_time, filename
FROM farm_a
GROUP BY filename;




-- Q5. When does each dataset end?
--     The latest timestamp in that dataset. Add the total span (end minus start) so you
--     can see how much history each dataset covers.
--     Check: do datasets from the same turbine overlap in time?
WITH start_and_end AS (
    SELECT MIN(time_stamp) as start_time, MAX(time_stamp) as end_time, filename
    FROM farm_a
    GROUP BY filename
)

SELECT start_time, end_time, end_time - start_time AS duration, filename
FROM start_and_end;



-----

WITH start_and_end_asset AS (
    SELECT MIN(time_stamp) as start_time, MAX(time_stamp) as end_time, filename, asset_id
    FROM farm_a
    GROUP BY filename, asset_id
)

SELECT start_time, end_time, end_time - start_time AS duration, filename
FROM start_and_end_asset
WHERE asset_id = 11;



-- Q6. How far apart are consecutive readings, in practice?
--     Within one dataset, sorted by time, measure the gap between each reading and the
--     one before it. Report the typical gap per dataset.
--     Check: is it really 10 minutes? Are there gaps that are much longer, or shorter?

WITH intervals AS (
    SELECT filename,
            time_stamp - LAG(time_stamp) OVER (PARTITION BY filename ORDER BY time_stamp) AS time_interval
    FROM farm_a
    ORDER BY filename, time_stamp
)

SELECT filename,
        median(time_interval) AS median_interval,
        min(time_interval) AS min_interval,
        max(time_interval) AS max_interval
FROM intervals
GROUP BY filename;
