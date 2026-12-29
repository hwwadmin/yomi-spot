-- 公共只读投影。关联时指定队列范围、命名空间、池和任务 ID。
-- 尚未被 SDK 记录的业务行没有对应记录，业务列表使用 LEFT JOIN。
CREATE OR REPLACE VIEW @schema@.task_runtime AS
SELECT j.data #>> '{Reference,Queue,Scope}' AS queue_scope,
       j.data #>> '{Reference,Queue,Pool,Namespace}' AS namespace,
       j.data #>> '{Reference,Queue,Pool,Name}' AS pool_name,
       j.task_id,
       GREATEST(1,(j.data->>'Round')::numeric) AS round,
       CASE WHEN j.terminal THEN j.data #>> '{Terminal,Outcome}'
            WHEN (j.data->>'Cancel')::boolean THEN 'cancel_pending'
            WHEN a.live THEN 'running'
            WHEN a.id IS NOT NULL THEN 'reclaim_pending'
            WHEN (j.data->>'RetryAt')::timestamptz > statement_timestamp() THEN 'backoff'
            ELSE 'pending' END AS status,
       COALESCE((j.data->>'Attempts')::bigint,0) AS attempts,
       COALESCE((j.data->>'FailureCount')::bigint,0) AS failure_count,
       NULLIF(j.data->>'RetryAt','0001-01-01T00:00:00Z')::timestamptz AS retry_at,
       CASE WHEN a.live THEN a.id END AS attempt_id,
       CASE WHEN a.live THEN a.data #>> '{Execution,ID,Session,Worker,ID}' END AS worker_id,
       CASE WHEN a.live THEN a.data #>> '{Execution,ID,Session,Worker,Source}' END AS worker_source,
       CASE WHEN a.live THEN (a.data->>'StartedAt')::timestamptz END AS started_at,
       CASE WHEN a.live THEN j.data #>> '{Progress,Stage}' END AS stage,
       CASE WHEN a.live THEN (j.data #>> '{Progress,Completed}')::bigint END AS completed,
       CASE WHEN a.live THEN (j.data #>> '{Progress,Total}')::bigint END AS total,
       CASE WHEN a.live THEN j.data #>> '{Progress,Unit}' END AS unit,
       (j.data->>'UpdatedAt')::timestamptz AS updated_at
FROM @schema@.jobs j
LEFT JOIN (
    SELECT pool,task_id,id,data,
           (data #>> '{Execution,ExpiresAt}')::timestamptz > statement_timestamp() AS live
    FROM @schema@.attempts WHERE active
) a ON a.pool=j.pool AND a.task_id=j.task_id;
