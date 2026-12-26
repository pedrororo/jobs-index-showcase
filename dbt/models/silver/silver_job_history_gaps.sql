-- Report missing evidence without creating events, versions or market activity.
-- Keep state-only rows visible even when the first archived change is recent.
WITH boundary AS (
    SELECT min(event_at) AS archive_start FROM {{ ref('silver_job_events') }}
),
current_versions AS (
    SELECT job_tracking_id, status FROM {{ ref('silver_job_history_scd2') }} WHERE is_current
)
SELECT coalesce(s.job_tracking_id, h.job_tracking_id) AS job_tracking_id,
       s.status AS state_status, h.status AS version_status, s.first_seen_at, s.last_seen_at,
       b.archive_start,
       CASE WHEN s.job_tracking_id IS NULL THEN 'NO_STATE'
            WHEN h.job_tracking_id IS NULL AND s.first_seen_at < b.archive_start THEN 'PRE_ARCHIVE'
            WHEN h.job_tracking_id IS NULL THEN 'NO_VERSION'
            ELSE 'STATUS_MISMATCH' END AS issue
FROM {{ ref('stg_job_state') }} s
FULL OUTER JOIN current_versions h ON h.job_tracking_id = s.job_tracking_id
CROSS JOIN boundary b
WHERE s.job_tracking_id IS NULL OR h.job_tracking_id IS NULL OR s.status IS DISTINCT FROM h.status
