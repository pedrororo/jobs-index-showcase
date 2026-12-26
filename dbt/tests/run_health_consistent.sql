-- Legacy runs can lack a volume metric on every row. Partial nulls, mixed
-- values and more than one row for the same source are never valid.
WITH health AS (SELECT * FROM {{ ref('stg_run_health') }})
SELECT run_id FROM health
GROUP BY run_id
HAVING count(*) <> count(DISTINCT source) + CASE WHEN count(source) = 0 THEN 1 ELSE 0 END
{% for name in ['run_status', 'started_at', 'raw_jobs', 'run_duration_s'] %}
    OR count(DISTINCT {{ name }}) > 1
    OR count({{ name }}) NOT IN (0, count(*))
{% endfor %}
