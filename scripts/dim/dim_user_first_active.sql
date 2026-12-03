-- ==============================================================================
-- Refresh the dimension after loading the DWD history and before building DWS.
-- An earlier backfill can move an existing user's first-active date. Refresh
-- the dimension first, then recompute affected user-day partitions so that
-- user classification, retention, and RFM use the same observed history.
-- ==============================================================================

USE mydb;

INSERT OVERWRITE TABLE mydb.dim_user_first_active
SELECT
    user_id,
    MIN(dt) AS first_active_date
FROM mydb.dwd_user_behavior_di
WHERE user_id IS NOT NULL      -- Exclude anonymous events from the user dimension.
GROUP BY user_id;

-- Report the population and date range before downstream aggregation.
SELECT COUNT(1) AS user_cnt, MIN(first_active_date) AS min_dt, MAX(first_active_date) AS max_dt
FROM mydb.dim_user_first_active;
