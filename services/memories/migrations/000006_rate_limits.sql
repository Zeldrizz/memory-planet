CREATE TABLE app.rate_limits (
 key_hash bytea NOT NULL,
 window_start timestamptz NOT NULL,
 hits integer NOT NULL CHECK(hits>0),
 PRIMARY KEY(key_hash,window_start)
);
