package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
)

const userColumns = `
id::text,
coalesce(email_normalized, ''),
coalesce(handle, ''),
display_name,
locale,
display_timezone,
state,
version,
auth_version,
created_at,
avatar,
map_preferences,
blocked_at IS NOT NULL,
EXISTS (
    SELECT 1
    FROM app.account_administrators a
    WHERE a.user_id = app.users.id
)
`

func scanUser(row pgx.Row) (identity.User, error) {
	var u identity.User
	err := row.Scan(
		&u.ID,
		&u.Email,
		&u.Handle,
		&u.DisplayName,
		&u.Locale,
		&u.Timezone,
		&u.State,
		&u.Version,
		&u.AuthVersion,
		&u.CreatedAt,
		&u.Avatar,
		&u.MapPreferences,
		&u.Blocked,
		&u.IsAdmin,
	)
	return u, Translate(err)
}

func (s *Store) Register(ctx context.Context, r identity.Registration, hash string, c identity.EmailChallenge) error {
	if r.ID == "" {
		r.ID = uuid.NewString()
	}
	return s.InTx(ctx, func(tx pgx.Tx) error { _, err := s.registerAccount(ctx, tx, r, hash, c); return err })
}

func (s *Store) registerAccount(ctx context.Context, tx pgx.Tx, r identity.Registration, hash string, c identity.EmailChallenge) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.users(id,email_normalized,handle,display_name,locale)
  VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, r.ID, r.Email, r.Handle, r.DisplayName, r.Locale)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `INSERT INTO app.user_credentials(user_id,password_hash) VALUES($1,$2)`, r.ID, hash); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO app.account_provisioning(owner_id) VALUES($1)`, r.ID); err != nil {
		return false, err
	}
	if err := s.accountEvent(ctx, tx, r.ID, "provisioning", 1, 1); err != nil {
		return false, err
	}
	if err := insertChallenge(ctx, tx, r.ID, r.Email, 1, c); err != nil {
		return false, err
	}
	return true, nil
}

func insertChallenge(
	ctx context.Context,
	tx pgx.Tx,
	user, email string,
	authVersion int64,
	c identity.EmailChallenge,
) error {
	id := uuid.NewString()
	_, err := tx.Exec(ctx, `
	INSERT INTO
	    app.email_tokens (
	        id,
	        user_id,
	        purpose,
	        token_hash,
	        email_snapshot,
	        auth_version_at_issue,
	        expires_at
	    )
	VALUES
	    ($1, $2, $3, $4, $5, $6, $7)
	`, id, user, c.Purpose, c.TokenHash, email, authVersion, c.ExpiresAt)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
	INSERT INTO
	    app.jobs (
	        owner_id,
	        kind,
	        aggregate_type,
	        aggregate_id,
	        dedupe_key,
	        sensitive_payload_encrypted,
	        sensitive_payload_key_id,
	        payload
	    )
	VALUES
	    (
	        $1,
	        'MAIL', 'email_token',
	        $2,
	        $3,
	        $4,
	        $5,
	        jsonb_build_object('expires_at', $6::timestamptz)
	    )
	`, user, id, "mail:"+id, c.EncryptedMail, c.KeyID, c.ExpiresAt)
	return err
}

func (s *Store) CredentialByEmail(ctx context.Context, email string) (identity.Credential, error) {
	return s.credential(ctx, `u.email_normalized=$1`, email)
}

func (s *Store) CredentialByID(ctx context.Context, id string) (identity.Credential, error) {
	return s.credential(ctx, `u.id=$1`, id)
}

func (s *Store) credential(ctx context.Context, predicate string, value string) (identity.Credential, error) {
	var c identity.Credential
	u := &c.User
	err := s.Pool.QueryRow(ctx, `
	SELECT u.id::text,
	    coalesce(u.email_normalized, ''),
	    coalesce(u.handle, ''),
	    u.display_name,
	    u.locale,
	    u.display_timezone,
	    u.state,
	    u.version,
	    u.auth_version,
	    u.created_at,
	    u.avatar,
	    u.map_preferences,
	    u.blocked_at IS NOT NULL,
	    EXISTS (
	        SELECT 1
	        FROM app.account_administrators a
	        WHERE a.user_id = u.id
	    ),
	    c.password_hash
	FROM app.users u
	    JOIN app.user_credentials c ON c.user_id = u.id
	WHERE `+predicate, value).Scan(
		&u.ID,
		&u.Email,
		&u.Handle,
		&u.DisplayName,
		&u.Locale,
		&u.Timezone,
		&u.State,
		&u.Version,
		&u.AuthVersion,
		&u.CreatedAt,
		&u.Avatar,
		&u.MapPreferences,
		&u.Blocked,
		&u.IsAdmin,
		&c.PasswordHash,
	)
	return c, Translate(err)
}

func (s *Store) ChallengeCredential(
	ctx context.Context,
	key identity.TokenLookup,
	purpose string,
) (identity.Credential, error) {
	if !key.Valid(purpose) {
		return identity.Credential{}, fault.New("invalid_token")
	}
	var id string
	err := s.Pool.QueryRow(ctx, `
	SELECT t.user_id::text
	FROM app.email_tokens t
	    JOIN app.users u ON u.id = t.user_id
	WHERE token_hash = $1
	    AND purpose = $2
	    AND consumed_at IS NULL
	    AND invalidated_at IS NULL
	    AND expires_at > now()
	    AND u.auth_version = t.auth_version_at_issue
	    AND u.state IN ('ACTIVE', 'PENDING_VERIFICATION')
	    AND u.blocked_at IS NULL
	`, key.Hash, purpose).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return identity.Credential{}, fault.New("invalid_token")
	}
	if err != nil {
		return identity.Credential{}, Translate(err)
	}
	return s.CredentialByID(ctx, id)
}

func (s *Store) VerifyEmail(ctx context.Context, hash []byte, user string, authVersion int64) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var state string
		var blocked bool
		var version int64
		if err := tx.QueryRow(ctx, `SELECT state,auth_version,blocked_at IS NOT NULL FROM app.users WHERE id=$1 FOR UPDATE`, user).
			Scan(&state, &version, &blocked); err != nil {
			return err
		}
		if blocked || state != "PENDING_VERIFICATION" || version != authVersion {
			return fault.New("invalid_token")
		}
		tag, err := tx.Exec(ctx, `
		UPDATE app.email_tokens
		SET consumed_at = now()
		WHERE user_id = $1
		    AND token_hash = $2
		    AND purpose = 'VERIFY_EMAIL'
		    AND consumed_at IS NULL
		    AND invalidated_at IS NULL
		    AND expires_at > now()
		    AND auth_version_at_issue = $3
		`, user, hash, authVersion)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("invalid_token")
		}
		_, err = tx.Exec(
			ctx,
			`
			UPDATE app.users
			SET state = 'ACTIVE',
			    email_verified_at = now(),
			    updated_at = now(),
			    version = version + 1
			WHERE id = $1
			`,
			user,
		)
		return err
	})
}

func (s *Store) AddChallenge(
	ctx context.Context,
	user string,
	authVersion int64,
	c identity.EmailChallenge,
) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var email string
		var version int64
		var state string
		var blocked bool
		if err := tx.QueryRow(ctx, `
		SELECT email_normalized,
		    auth_version,
		    state,
		    blocked_at IS NOT NULL
		FROM app.users
		WHERE id = $1
		FOR UPDATE
		`, user).
			Scan(&email, &version, &state, &blocked); err != nil {
			return err
		}
		if blocked || version != authVersion || (state != "ACTIVE" && state != "PENDING_VERIFICATION") {
			return nil
		}
		return insertChallenge(ctx, tx, user, email, version, c)
	})
}

func (s *Store) ResetPassword(ctx context.Context, key identity.TokenLookup, passwordHash string) error {
	return s.resetPassword(ctx, key, passwordHash, "")
}

func (s *Store) resetPassword(ctx context.Context, key identity.TokenLookup, passwordHash, expectedOwner string) error {
	if !key.Valid(identity.ResetPurpose) {
		return fault.New("invalid_token")
	}
	hash := key.Hash
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var user string
		if err := tx.QueryRow(ctx, `SELECT user_id::text FROM app.email_tokens WHERE token_hash=$1 AND purpose='RESET_PASSWORD'`, hash).
			Scan(&user); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fault.New("invalid_token")
			}
			return Translate(err)
		}
		if expectedOwner != "" && user != expectedOwner {
			return fault.New("invalid_token")
		}
		var authVersion int64
		var state string
		var blocked bool
		if err := tx.QueryRow(ctx, `SELECT auth_version,state,blocked_at IS NOT NULL FROM app.users WHERE id=$1 FOR UPDATE`, user).
			Scan(&authVersion, &state, &blocked); err != nil {
			return err
		}
		if blocked || (state != "ACTIVE" && state != "PENDING_VERIFICATION") {
			return fault.New("invalid_token")
		}
		tag, err := tx.Exec(ctx, `
		UPDATE app.email_tokens
		SET consumed_at = now()
		WHERE user_id = $1
		    AND token_hash = $2
		    AND purpose = 'RESET_PASSWORD'
		    AND consumed_at IS NULL
		    AND invalidated_at IS NULL
		    AND expires_at > now()
		    AND auth_version_at_issue = $3
		`, user, hash, authVersion)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("invalid_token")
		}
		if _, err = tx.Exec(
			ctx,
			`
			UPDATE app.user_credentials
			SET password_hash = $2,
			    password_changed_at = now(),
			    version = version + 1
			WHERE user_id = $1
			`,
			user,
			passwordHash,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `
		UPDATE app.users
		SET state = 'ACTIVE',
		    email_verified_at = coalesce(email_verified_at, now()),
		    auth_version = auth_version + 1,
		    version = version + 1,
		    updated_at = now()
		WHERE id = $1
		`, user); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.sessions SET revoked_at=now() WHERE user_id=$1 AND revoked_at IS NULL`,
			user,
		); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
		UPDATE app.email_tokens
		SET invalidated_at = now()
		WHERE user_id = $1
		    AND consumed_at IS NULL
		    AND invalidated_at IS NULL
		`, user)
		return err
	})
}

func (s *Store) CreateSession(
	ctx context.Context,
	user string,
	authVersion int64,
	hash []byte,
	keyID string,
) (identity.Session, error) {
	var session identity.Session
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		session.User, err = scanUser(
			tx.QueryRow(
				ctx,
				`SELECT `+userColumns+` FROM app.users WHERE id=$1 AND state='ACTIVE' AND provisioned_at IS NOT NULL AND blocked_at IS NULL AND auth_version=$2 FOR UPDATE`,
				user,
				authVersion,
			),
		)
		if err != nil {
			return err
		}
		session.CSRFKeyID = keyID
		return tx.QueryRow(ctx, `
		INSERT INTO
		    app.sessions (
		        user_id,
		        token_hash,
		        csrf_key_id,
		        auth_version,
		        idle_expires_at,
		        absolute_expires_at
		    )
		VALUES
		    ($1, $2, $3, $4, now() + interval '7 days', now() + interval '30 days')
		RETURNING
		    id::text,
		    idle_expires_at,
		    absolute_expires_at
		`, user, hash, keyID, authVersion).Scan(&session.ID, &session.IdleExpiresAt, &session.AbsoluteExpiresAt)
	})
	return session, err
}

// readSession performs only the authoritative read. Advisory activity writes
// run in a separate transaction, so their timeout cannot abort this snapshot.
func (s *Store) readSession(ctx context.Context, key identity.TokenLookup) (identity.Session, time.Time, error) {
	if !key.Valid(identity.SessionPurpose) {
		return identity.Session{}, time.Time{}, fault.New("authentication_required")
	}
	hash := key.Hash
	var result identity.Session
	var lastSeen time.Time
	u := &result.User
	err := s.Pool.QueryRow(ctx, `
	SELECT s.id::text,
	    s.csrf_key_id,
	    s.idle_expires_at,
	    s.absolute_expires_at,
	    u.id::text,
	    coalesce(u.email_normalized, ''),
	    coalesce(u.handle, ''),
	    u.display_name,
	    u.locale,
	    u.display_timezone,
	    u.state,
	    u.version,
	    u.auth_version,
	    u.created_at,
	    u.avatar,
	    u.map_preferences,
	    u.blocked_at IS NOT NULL,
	    EXISTS (
	        SELECT 1
	        FROM app.account_administrators a
	        WHERE a.user_id = u.id
	    ),
	    s.last_seen_at
	FROM app.sessions s
	    JOIN app.users u ON u.id = s.user_id
	WHERE s.token_hash = $1
	    AND s.revoked_at IS NULL
	    AND s.idle_expires_at > now()
	    AND s.absolute_expires_at > now()
	    AND s.auth_version = u.auth_version
	    AND u.state = 'ACTIVE'
	    AND u.provisioned_at IS NOT NULL
	    AND u.blocked_at IS NULL
	`, hash).Scan(
		&result.ID,
		&result.CSRFKeyID,
		&result.IdleExpiresAt,
		&result.AbsoluteExpiresAt,
		&u.ID,
		&u.Email,
		&u.Handle,
		&u.DisplayName,
		&u.Locale,
		&u.Timezone,
		&u.State,
		&u.Version,
		&u.AuthVersion,
		&u.CreatedAt,
		&u.Avatar,
		&u.MapPreferences,
		&u.Blocked,
		&u.IsAdmin,
		&lastSeen,
	)
	if err != nil {
		return result, lastSeen, Translate(err)
	}
	return result, lastSeen, nil
}

func (s *Store) touchSession(ctx context.Context, id string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.sessions SET last_seen_at=now(),
  idle_expires_at=least(absolute_expires_at,now()+interval '7 days')
  WHERE id=$1 AND last_seen_at<now()-interval '5 minutes' AND revoked_at IS NULL`, id)
		return err
	})
}

func (s *Store) FindSession(ctx context.Context, key identity.TokenLookup) (identity.Session, error) {
	result, lastSeen, err := s.readSession(ctx, key)
	if err != nil {
		return result, err
	}
	if time.Since(lastSeen) > 5*time.Minute {
		touch, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		_ = s.touchSession(touch, result.ID)
		cancel()
	}
	return result, nil
}

func (s *Store) RevokeSession(ctx context.Context, user, session string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx,
			`UPDATE app.sessions SET revoked_at=now() WHERE id=$1 AND user_id=$2 AND revoked_at IS NULL`,
			session, user)
		return err
	})
}

func (s *Store) RevokeAllSessions(ctx context.Context, user string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`UPDATE app.users SET auth_version=auth_version+1 WHERE id=$1`,
			user,
		); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.sessions SET revoked_at=now() WHERE user_id=$1 AND revoked_at IS NULL`,
			user,
		)
		return err
	})
}

func (s *Store) Sessions(ctx context.Context, user, current string) ([]identity.SessionInfo, error) {
	rows, err := s.Pool.Query(ctx, `
	SELECT s.id::text,
	    s.created_at,
	    s.last_seen_at,
	    least(s.idle_expires_at, s.absolute_expires_at)
	FROM app.sessions s
	    JOIN app.users u ON u.id = s.user_id
	WHERE user_id = $1
	    AND revoked_at IS NULL
	    AND idle_expires_at > now()
	    AND absolute_expires_at > now()
	    AND s.auth_version = u.auth_version
	ORDER BY created_at DESC
	LIMIT 100
	`, user)
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	result := []identity.SessionInfo{}
	for rows.Next() {
		var item identity.SessionInfo
		if err = rows.Scan(&item.ID, &item.CreatedAt, &item.LastSeenAt, &item.ExpiresAt); err != nil {
			return nil, err
		}
		item.Current = item.ID == current
		result = append(result, item)
	}
	return result, Translate(rows.Err())
}

func (s *Store) ChangePassword(ctx context.Context, user string, authVersion int64, hash string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
		UPDATE app.users
		SET auth_version = auth_version + 1,
		    version = version + 1,
		    updated_at = now()
		WHERE id = $1
		    AND auth_version = $2
		    AND state = 'ACTIVE'
		    AND blocked_at IS NULL
		`, user, authVersion)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`
			UPDATE app.user_credentials
			SET password_hash = $2,
			    password_changed_at = now(),
			    version = version + 1
			WHERE user_id = $1
			`,
			user,
			hash,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.sessions SET revoked_at=now() WHERE user_id=$1 AND revoked_at IS NULL`,
			user,
		); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
		UPDATE app.email_tokens
		SET invalidated_at = now()
		WHERE user_id = $1
		    AND consumed_at IS NULL
		    AND invalidated_at IS NULL
		`, user)
		return err
	})
}

func (s *Store) HitRateLimit(ctx context.Context, key []byte, window time.Duration, max int) (bool, error) {
	var hits int
	err := s.Pool.QueryRow(ctx, `
	INSERT INTO
	    app.rate_limits (key_hash, window_start, hits)
	VALUES
	    (
	        $1,
	        date_bin($2::double precision * interval '1 second', now(), '2000-01-01'::timestamptz),
	        1
	    )
	ON CONFLICT (key_hash, window_start) DO UPDATE
	SET
	    hits = least(app.rate_limits.hits + 1, $3 + 1)
	RETURNING
	    hits
	`, key, window.Seconds(), max).Scan(&hits)
	if err != nil {
		return false, Translate(err)
	}
	return hits <= max, nil
}

var _ identity.Repository = (*Store)(nil)
