-- The sample includes every run from the first listing of every job.
SELECT job_tracking_id, issue
FROM {{ ref('silver_job_history_gaps') }}
