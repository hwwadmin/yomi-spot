CREATE INDEX jobs_pending ON @schema@.jobs(pool,seq) WHERE NOT terminal;
CREATE INDEX attempts_active ON @schema@.attempts(pool) WHERE active;
