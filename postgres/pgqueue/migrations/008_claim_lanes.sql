-- 单路由独立额度的只读授权投影。授权切换在同一事务撤销旧投影。
CREATE TABLE @schema@.claim_lanes(
 pool text NOT NULL REFERENCES @schema@.control(pool),
 session_id text NOT NULL,
 allocation_id jsonb NOT NULL,
 allocation jsonb NOT NULL,
 revision bigint NOT NULL DEFAULT 0,
 PRIMARY KEY(pool,session_id)
);
-- 不在每次领取解压整个授权文档。
ALTER TABLE @schema@.control ADD COLUMN allocation_id jsonb GENERATED ALWAYS AS (allocation->'ID') STORED;
