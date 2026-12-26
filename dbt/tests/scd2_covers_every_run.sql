-- Multiple event types in one run produce exactly one job version.
WITH expected AS (
    SELECT DISTINCT job_tracking_id, run_id
    FROM {{ ref('silver_job_events') }}
    WHERE event_type IN ('JOB_OPENED','JOB_UPDATED','JOB_REOPENED','JOB_RETURNED','JOB_MISSING','JOB_CLOSED')
),
actual AS (
    SELECT job_tracking_id, run_id, count(*) AS versions
    FROM {{ ref('silver_job_history_scd2') }}
    GROUP BY job_tracking_id, run_id
)
SELECT coalesce(e.job_tracking_id, a.job_tracking_id) AS job_tracking_id,
       coalesce(e.run_id, a.run_id) AS run_id, a.versions
FROM expected e FULL OUTER JOIN actual a
  ON a.job_tracking_id = e.job_tracking_id AND a.run_id = e.run_id
WHERE e.run_id IS NULL OR a.versions IS NULL OR a.versions <> 1
