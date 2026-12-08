-- Populated only by an explicit, verified migration of old opaque tokens.
-- New signed tokens need no locator. Empty/missing locators never trigger a
-- search across account shards; the request receives the normal invalid-token
-- result until its old row has been migrated.
CREATE TABLE app.legacy_token_locators (
  purpose text NOT NULL CHECK (purpose IN ('SESSION', 'VERIFY_EMAIL', 'RESET_PASSWORD')),
  token_hash bytea NOT NULL CHECK (octet_length(token_hash)=32),
  owner_id uuid NOT NULL,
  PRIMARY KEY (purpose,token_hash)
);
