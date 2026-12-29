CREATE TABLE @schema@.pools (
 namespace text NOT NULL,
 pool text NOT NULL,
 holder text NOT NULL DEFAULT '',
 epoch bigint NOT NULL DEFAULT 0,
 expires_at timestamptz NOT NULL DEFAULT '-infinity',
 revision bigint NOT NULL DEFAULT 0,
 snapshot jsonb NOT NULL DEFAULT '{}',
 PRIMARY KEY(namespace,pool)
);
