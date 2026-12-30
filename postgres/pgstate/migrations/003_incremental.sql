-- 先锁定旧格式。旧控制器的整池快照读写必须在迁移后失效。
ALTER TABLE @schema@.pools RENAME COLUMN snapshot TO header;
DO $$
BEGIN
 IF EXISTS (SELECT 1 FROM @schema@.pools WHERE expires_at > clock_timestamp()) THEN
  RAISE EXCEPTION 'release active control leases before migrating state to 003';
 END IF;
END $$;

-- 保留数组原有的插入顺序，更新同一身份不会改变位置。会话用完整 Session 作键。
CREATE TABLE @schema@.pool_records (
 namespace text NOT NULL,
 pool text NOT NULL,
 kind text NOT NULL CHECK (kind IN ('node','session','operation','notification','purchase','maintenance')),
 id jsonb NOT NULL,
 body jsonb NOT NULL,
 seq bigint GENERATED ALWAYS AS IDENTITY,
 archived_at timestamptz,
 PRIMARY KEY (namespace,pool,kind,id),
 FOREIGN KEY (namespace,pool) REFERENCES @schema@.pools (namespace,pool) ON DELETE CASCADE,
 CHECK (archived_at IS NULL OR kind='session')
);

INSERT INTO @schema@.pool_records(namespace,pool,kind,id,body)
SELECT p.namespace,p.pool,x.kind,
 CASE x.kind WHEN 'node' THEN r.item#>'{Owner,NodeID}'
             WHEN 'purchase' THEN r.item->'OperationID'
             ELSE r.item->'ID' END,
 r.item
FROM @schema@.pools p
CROSS JOIN LATERAL (VALUES ('node','Nodes'),('session','Sessions'),('operation','Operations'),
 ('notification','Notifications'),('purchase','Purchases')) AS x(kind,field)
CROSS JOIN LATERAL jsonb_array_elements(nullif(p.header->x.field,'null'::jsonb)) WITH ORDINALITY r(item,ord)
ORDER BY p.namespace,p.pool,x.kind,r.ord;

INSERT INTO @schema@.pool_records(namespace,pool,kind,id,body)
SELECT namespace,pool,'maintenance',to_jsonb(k),to_jsonb(k)
FROM @schema@.pools p CROSS JOIN LATERAL jsonb_each(nullif(p.header->'ResidentMaintenance','null'::jsonb)) m(k,v)
WHERE v='true'::jsonb;

-- 每个常驻身份保留最高代，含已退出的最后一代。竞价会话须等节点历史可安全清理。
WITH ranked AS (
 SELECT seq,row_number() OVER (PARTITION BY namespace,pool,id#>>'{Worker,ID}'
         ORDER BY (id->>'Generation')::numeric DESC,seq DESC) AS pos
 FROM @schema@.pool_records WHERE kind='session' AND id#>>'{Worker,Source}'='resident'
)
UPDATE @schema@.pool_records r SET archived_at=statement_timestamp()
FROM ranked WHERE ranked.pos>1 AND r.seq=ranked.seq;

CREATE INDEX records_live ON @schema@.pool_records(namespace,pool,seq) WHERE archived_at IS NULL;
CREATE INDEX records_archive ON @schema@.pool_records(namespace,pool,seq) WHERE archived_at IS NOT NULL;
CREATE INDEX resident_heads ON @schema@.pool_records(namespace,pool,(id#>>'{Worker,ID}'))
 WHERE archived_at IS NULL AND kind='session' AND id#>>'{Worker,Source}'='resident';
-- 同一进程不能跨队列或代次重新登记。历史行也参与唯一约束。
CREATE UNIQUE INDEX resident_boots ON @schema@.pool_records(namespace,pool,(id#>>'{Worker,ID}'),(id->>'BootID'))
 WHERE kind='session' AND id#>>'{Worker,Source}'='resident' AND id->>'BootID'<>'';

UPDATE @schema@.pools SET header=header-ARRAY['Sessions','Nodes','Operations','Notifications','Purchases','ResidentMaintenance'];
