{{ config(
    materialized='incremental',
    unique_key=['job_tracking_id', 'version'],
    incremental_strategy=replace_strategy(),
    on_schema_change='fail',
    liquid_clustered_by=(['job_tracking_id'] if target.type == 'databricks' else none)
) }}
-- SCD Type 2 history: one version per run that changed a job.
--   valid_from  when the version was first observed
--   valid_to    when the next version started (NULL for the current one)
-- Point in time: valid_from <= T AND (valid_to IS NULL OR valid_to > T)
--
-- Compare immutable events by job and run. A timestamp watermark misses late
-- arrivals, ties across jobs and the first batch after an empty build.
-- Re-window only affected jobs, retaining even versions whose original files
-- are temporarily unavailable. Coverage tests surface missing source files.
WITH status_events AS (
    SELECT
        job_tracking_id, run_id, event_at, event_type, changed_fields,
        title, company, collector, company_key, link,
        CASE event_type
            WHEN 'JOB_MISSING' THEN 'POSSIBLY_CLOSED'
            WHEN 'JOB_CLOSED' THEN 'CLOSED'
            ELSE 'OPEN'
        END AS status
    FROM {{ ref('silver_job_events') }} e
    WHERE event_type IN ('JOB_OPENED', 'JOB_UPDATED', 'JOB_REOPENED', 'JOB_RETURNED', 'JOB_MISSING', 'JOB_CLOSED')
    {% if is_incremental() %}
      AND NOT EXISTS (
          SELECT 1 FROM {{ this }} t
          WHERE t.job_tracking_id = e.job_tracking_id AND t.run_id = e.run_id
      )
    {% endif %}
),
per_run AS (
    -- A run can emit several events for one job (JOB_REOPENED + JOB_UPDATED).
    SELECT
        job_tracking_id,
        run_id,
        min(event_at) AS valid_from,
        any_value(status) AS status,
        {{ sorted_join('array_agg(DISTINCT event_type)') }} AS change_types,
        array_distinct(flatten(array_agg(coalesce(changed_fields, {{ empty_string_array() }})))) AS changed_fields,
        any_value(title) AS title,
        any_value(company) AS company,
        any_value(collector) AS collector,
        any_value(company_key) AS company_key,
        any_value(link) AS link
    FROM status_events
    GROUP BY job_tracking_id, run_id
),
timeline AS (
    SELECT * FROM per_run
    {% if is_incremental() %}
    UNION ALL
    SELECT job_tracking_id, run_id, valid_from, status, change_types, changed_fields,
           title, company, collector, company_key, link
    FROM {{ this }}
    WHERE job_tracking_id IN (SELECT job_tracking_id FROM per_run)
    {% endif %}
)
SELECT
    job_tracking_id, row_number() OVER w AS version, valid_from,
    lead(valid_from) OVER w AS valid_to, lead(valid_from) OVER w IS NULL AS is_current,
    status, change_types, changed_fields, title, company, collector, company_key, link, run_id
FROM timeline
WINDOW w AS (PARTITION BY job_tracking_id ORDER BY valid_from, run_id)
