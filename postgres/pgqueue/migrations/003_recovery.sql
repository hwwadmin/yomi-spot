CREATE TABLE @schema@.invalidations (
 pool text NOT NULL,
 notification text NOT NULL,
 session_id text NOT NULL,
 PRIMARY KEY(pool,notification)
);
CREATE INDEX invalid_session ON @schema@.invalidations(pool,session_id);
