-- Every job has an ID and was first seen no later than it was last seen.
SELECT job_tracking_id FROM {{ ref('stg_job_state') }}
WHERE trim(job_tracking_id) = '' OR first_seen_at > last_seen_at
