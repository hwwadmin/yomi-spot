-- 仅给内置队列中显式设置保留期的结果建立清理索引。保留终态、去重和提交证据。
ALTER TABLE @schema@.jobs ADD COLUMN result_expires_at timestamptz;
UPDATE @schema@.jobs SET result_expires_at=(data->>'ResultUntil')::timestamptz
WHERE terminal AND output IS NOT NULL AND (data->>'ResultRetention')::bigint>0;
CREATE INDEX jobs_result_expiry ON @schema@.jobs(pool,result_expires_at)
 WHERE result_expires_at IS NOT NULL;
