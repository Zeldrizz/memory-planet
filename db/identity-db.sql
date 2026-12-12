-- Каждый файл применяется к отдельной базе своего сервиса.
CREATE SCHEMA IF NOT EXISTS app;

CREATE TABLE app.command_results (
  actor_id uuid NOT NULL,
  operation text NOT NULL,
  idempotency_key text NOT NULL CHECK (char_length(idempotency_key) BETWEEN 1 AND 128),
  request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
  status integer NOT NULL CHECK (status BETWEEN 200 AND 599),
  response jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL DEFAULT now() + CAST('24 hours' AS interval),
  finalized boolean NOT NULL DEFAULT TRUE,
  operation_id uuid,
  PRIMARY KEY (actor_id, operation, idempotency_key),
  CHECK (expires_at > created_at)
);

CREATE INDEX command_expiry
  ON app.command_results (expires_at);

CREATE INDEX command_pending_operation
  ON app.command_results (operation_id)
  WHERE NOT finalized;

CREATE TABLE app.outbox (
  event_id uuid PRIMARY KEY,
  subject text NOT NULL,
  body bytea NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz,
  CHECK (octet_length(body) <= 262144)
);

CREATE INDEX outbox_pending
  ON app.outbox (created_at, event_id)
  WHERE published_at IS NULL;

CREATE TABLE app.inbox (
  consumer text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- outbox_read возвращает отправителю до 32 событий за пакет. Публикация подтверждается после PubAck.
PREPARE outbox_read AS
  SELECT event_id, subject, body
  FROM app.outbox
  WHERE published_at IS NULL
  ORDER BY created_at, event_id
  LIMIT 32;

-- command_lookup возвращает сохранённый результат после проверки совпадения request_hash.
PREPARE command_lookup(uuid, text, text) AS
  SELECT request_hash, status, response
  FROM app.command_results
  WHERE actor_id = $1
    AND operation = $2
    AND idempotency_key = $3
    AND (expires_at > now() OR NOT finalized);

-- Аккаунты, сеансы и задания отправки писем.
CREATE TABLE app.accounts (
  id uuid PRIMARY KEY,
  email text NOT NULL,
  handle text NOT NULL,
  display_name text NOT NULL,
  password_hash text NOT NULL,
  state text NOT NULL CHECK (state IN ('PENDING_VERIFICATION', 'ACTIVE', 'DELETING', 'DELETED')),
  generation bigint NOT NULL DEFAULT 1 CHECK (generation > 0),
  auth_version bigint NOT NULL DEFAULT 1 CHECK (auth_version > 0),
  blocked boolean NOT NULL DEFAULT FALSE,
  is_admin boolean NOT NULL DEFAULT FALSE,
  version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
  settings jsonb NOT NULL DEFAULT '{}',
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX accounts_email
  ON app.accounts ((lower(email)));

CREATE UNIQUE INDEX accounts_handle
  ON app.accounts ((lower(handle)));

-- Каталог логинов распределяется по нормализованному логину, отдельно от корзины аккаунта.
CREATE TABLE app.login_directory (
  kind text NOT NULL CHECK (kind IN ('email', 'handle')),
  login text NOT NULL CHECK (login = lower(login)),
  owner_id uuid NOT NULL,
  command_id uuid NOT NULL,
  state text NOT NULL CHECK (state IN ('RESERVED', 'ACTIVE')),
  PRIMARY KEY (kind, login)
);

PREPARE resolve_login(text, text) AS
  SELECT owner_id FROM app.login_directory
  WHERE kind = $1 AND login = lower($2) AND state = 'ACTIVE';

CREATE TABLE app.sessions (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.accounts (id) ON DELETE CASCADE,
  token_hash bytea NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
  csrf_hash bytea NOT NULL CHECK (octet_length(csrf_hash) = 32),
  expires_at timestamptz NOT NULL,
  revoked_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX sessions_owner
  ON app.sessions (owner_id, id);

CREATE INDEX sessions_expiry
  ON app.sessions (expires_at)
  WHERE revoked_at IS NULL;

CREATE TABLE app.mail_jobs (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.accounts (id),
  purpose text NOT NULL CHECK (purpose IN ('VERIFY', 'RESET')),
  token_hash bytea NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
  -- До отправки воркеру нужны исходные байты токена. Ключ шифрования хранится вне базы.
  encrypted_token bytea,
  delivery_state text NOT NULL DEFAULT 'QUEUED'
    CHECK (delivery_state IN ('QUEUED', 'SENDING', 'ACCEPTED', 'UNKNOWN', 'FAILED')),
  expires_at timestamptz NOT NULL,
  sent_at timestamptz,
  used_at timestamptz,
  CHECK ((delivery_state = 'ACCEPTED') = (sent_at IS NOT NULL)),
  CHECK ((delivery_state IN ('QUEUED', 'SENDING', 'UNKNOWN')) = (encrypted_token IS NOT NULL))
);

CREATE INDEX mail_jobs_owner
  ON app.mail_jobs (owner_id);

CREATE INDEX mail_jobs_pending
  ON app.mail_jobs (expires_at, id)
  WHERE delivery_state = 'QUEUED';

-- identity_read читает сеанс и текущее состояние аккаунта. Выдача делегирования повторяет эту проверку.
PREPARE identity_read(bytea) AS
  SELECT a.id,
         a.state,
         a.generation,
         a.auth_version,
         a.blocked,
         s.id AS session_id,
         s.csrf_hash,
         s.expires_at
  FROM app.sessions AS s INNER JOIN app.accounts AS a ON a.id = s.owner_id
  WHERE s.token_hash = $1
    AND s.revoked_at IS NULL
    AND s.expires_at > now()
    AND a.state = 'ACTIVE'
    AND NOT a.blocked;

-- identity_subjects получает статусы пользователей одним SQL-пакетом для владельцев на конкретном шарде.
PREPARE identity_subjects(uuid[]) AS
  SELECT id, state, blocked, generation, auth_version, display_name
  FROM app.accounts
  WHERE id = ANY($1) AND cardinality($1) <= 200;

-- Владелец, сеанс и версия поступают из проверенного делегирования.
PREPARE session_authority(uuid, uuid, bigint) AS
  SELECT a.id, a.display_name, a.blocked, a.state, a.generation, a.auth_version
  FROM app.sessions AS s
  JOIN app.accounts AS a ON a.id = s.owner_id
  WHERE s.id = $1 AND a.id = $2 AND a.auth_version = $3
    AND s.revoked_at IS NULL AND s.expires_at > now()
    AND a.state = 'ACTIVE' AND NOT a.blocked;

PREPARE session_revoke(uuid, uuid) AS
  UPDATE app.sessions
  SET revoked_at = now()
  WHERE owner_id = $1 AND id = $2 AND revoked_at IS NULL;

-- Журнал административных команд. Запись берётся из outbox вместе с ID команды.
-- Один административный раздел на сервис; повтор команды сохраняет прежний ID записи.
CREATE TABLE app.admin_audit (
  id bigint PRIMARY KEY CHECK (id > 0),
  command_id uuid NOT NULL UNIQUE,
  actor_id uuid NOT NULL,
  target_id text NOT NULL,
  action text NOT NULL CHECK (action IN ('account.block', 'account.unblock', 'account.revoke_sessions')),
  reason text NOT NULL CHECK (char_length(reason) BETWEEN 1 AND 200),
  previous_limit_bytes bigint CHECK (previous_limit_bytes >= 0),
  limit_bytes bigint CHECK (limit_bytes >= 0),
  created_at timestamptz NOT NULL,
  CHECK (id % 2 = 0)
);

PREPARE admin_audit_page(bigint) AS
  SELECT id, actor_id, target_id, action, reason, previous_limit_bytes, limit_bytes, created_at
  FROM app.admin_audit
  WHERE $1 IS NULL OR id < $1
  ORDER BY id DESC
  LIMIT 51;
