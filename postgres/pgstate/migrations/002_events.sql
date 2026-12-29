CREATE TABLE @schema@.events (
 namespace text NOT NULL,
 pool text NOT NULL,
 id text NOT NULL,
 observed_at timestamptz NOT NULL,
 event jsonb NOT NULL,
 PRIMARY KEY(namespace,pool,id)
);
CREATE INDEX events_time ON @schema@.events(namespace,pool,observed_at);
