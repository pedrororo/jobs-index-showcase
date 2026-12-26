-- A title change starts a new version, and the version before it keeps the old title.
WITH versions AS (
    SELECT job_tracking_id, version, changed_fields, title,
           lag(title) OVER (PARTITION BY job_tracking_id ORDER BY version) AS previous_title
    FROM {{ ref('silver_job_history_scd2') }}
)
SELECT job_tracking_id, version, title
FROM versions
WHERE version > 1
  AND array_contains(changed_fields, 'title')
  AND title IS NOT DISTINCT FROM previous_title
