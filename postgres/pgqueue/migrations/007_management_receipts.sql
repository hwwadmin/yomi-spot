-- 操作回执与任务、业务更新一同提交。未确定业务重放窗口，不自动删除。
CREATE TABLE @schema@.management_receipts (
 pool text NOT NULL,
 request_id text NOT NULL,
 fingerprint text NOT NULL,
 receipt jsonb NOT NULL,
 PRIMARY KEY(pool,request_id)
);
