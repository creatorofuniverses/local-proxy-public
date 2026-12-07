package keys

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Repo persists Key records in the api_keys table. *Repo satisfies the
// keys.Source interface consumed by the hot-path resolver (Task 9): its
// Get returns (nil, nil) for a key that genuinely does not exist, and a
// non-nil error only when the store itself is unreachable — that
// distinction is what lets a caller tell "bad credential" (401) apart from
// "infrastructure outage" (503).
type Repo struct{ pool *pgxpool.Pool }

func NewRepo(pool *pgxpool.Pool) *Repo { return &Repo{pool: pool} }

// Insert persists a newly generated key. If k.CreatedAt is zero it is
// populated with the current time.
func (r *Repo) Insert(ctx context.Context, k Key) error {
	createdAt := k.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	providers := k.Providers
	if providers == nil {
		providers = []string{} // column is NOT NULL; nil means "unrestricted", not "absent"
	}
	_, err := r.pool.Exec(ctx, `
		INSERT INTO api_keys (keyid, secret_sha256, project, providers, note, created_at, expires_at, revoked_at, last_used_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		k.KeyID, k.SecretSHA256, k.Project, providers, k.Note, createdAt, k.ExpiresAt, k.RevokedAt, k.LastUsedAt)
	return err
}

// Get looks up a single key by id. It returns (nil, nil) when no such key
// exists and a non-nil error only when the lookup itself failed (e.g. the
// database is unreachable) — never both, and never a key alongside an
// error. Callers must preserve this distinction: a missing key is a 401,
// an unreachable store is a 503.
func (r *Repo) Get(ctx context.Context, keyid string) (*Key, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT keyid, secret_sha256, project, providers, note, created_at, expires_at, revoked_at, last_used_at
		FROM api_keys WHERE keyid = $1`, keyid)
	var k Key
	err := row.Scan(&k.KeyID, &k.SecretSHA256, &k.Project, &k.Providers, &k.Note,
		&k.CreatedAt, &k.ExpiresAt, &k.RevokedAt, &k.LastUsedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &k, nil
}

// List returns keys for project (all projects if project is ""), ordered
// newest first. Revoked keys are excluded unless includeRevoked is true.
func (r *Repo) List(ctx context.Context, project string, includeRevoked bool) ([]Key, error) {
	query := `
		SELECT keyid, secret_sha256, project, providers, note, created_at, expires_at, revoked_at, last_used_at
		FROM api_keys
		WHERE ($1 = '' OR project = $1)`
	if !includeRevoked {
		query += ` AND revoked_at IS NULL`
	}
	query += ` ORDER BY created_at DESC`

	rows, err := r.pool.Query(ctx, query, project)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Key
	for rows.Next() {
		var k Key
		if err := rows.Scan(&k.KeyID, &k.SecretSHA256, &k.Project, &k.Providers, &k.Note,
			&k.CreatedAt, &k.ExpiresAt, &k.RevokedAt, &k.LastUsedAt); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Revoke marks a key revoked and notifies any listener (Task 17) on the
// keys_changed channel so caches can invalidate promptly. It fails if the
// key does not exist or is already revoked, so a caller cannot mistake a
// no-op for a real revocation.
func (r *Repo) Revoke(ctx context.Context, keyid string) error {
	tag, err := r.pool.Exec(ctx,
		`UPDATE api_keys SET revoked_at = now() WHERE keyid = $1 AND revoked_at IS NULL`, keyid)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("key %q not found or already revoked", keyid)
	}
	// Best-effort: the revocation above already committed, so the key is
	// revoked regardless of what happens next. pg_notify is an optimisation
	// — the Resolver's TTL cache (Task 9) is the correctness backstop, so a
	// failed notify costs at most one TTL's worth of staleness, never an
	// inconsistent result. Do not turn this into the error path: doing so
	// would report a successful revoke as a failure.
	if _, notifyErr := r.pool.Exec(ctx, `SELECT pg_notify('keys_changed', $1)`, keyid); notifyErr != nil {
		slog.Warn("keys: pg_notify failed after revoke", "keyid", keyid, "error", notifyErr)
	}
	return nil
}

// Rotate issues a fresh key carrying forward the project, providers, note
// and expiry of oldKeyID, then revokes oldKeyID — both inside one
// transaction, so a caller never observes a state with two live keys or
// zero. It returns the new key's full presentable secret and record.
func (r *Repo) Rotate(ctx context.Context, oldKeyID string) (string, Key, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return "", Key{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	var old Key
	err = tx.QueryRow(ctx, `
		SELECT project, providers, note, expires_at
		FROM api_keys WHERE keyid = $1 AND revoked_at IS NULL FOR UPDATE`, oldKeyID).
		Scan(&old.Project, &old.Providers, &old.Note, &old.ExpiresAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", Key{}, fmt.Errorf("key %q not found or already revoked", oldKeyID)
		}
		return "", Key{}, err
	}

	full, newKey, err := Generate(old.Project, old.Providers)
	if err != nil {
		return "", Key{}, err
	}
	newKey.Note = old.Note
	newKey.ExpiresAt = old.ExpiresAt

	if _, err := tx.Exec(ctx, `
		INSERT INTO api_keys (keyid, secret_sha256, project, providers, note, created_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		newKey.KeyID, newKey.SecretSHA256, newKey.Project, newKey.Providers, newKey.Note, newKey.CreatedAt, newKey.ExpiresAt,
	); err != nil {
		return "", Key{}, err
	}

	if _, err := tx.Exec(ctx,
		`UPDATE api_keys SET revoked_at = now() WHERE keyid = $1`, oldKeyID,
	); err != nil {
		return "", Key{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return "", Key{}, err
	}

	// pg_notify is only delivered to listeners once the transaction that
	// issued it commits, so this must run after Commit, not inside the tx —
	// and, critically, it must be best-effort. The commit above already made
	// the new key live and the old one revoked; the new secret existed only
	// in the local `full` variable, so returning an error here after a
	// successful commit would report the rotation as failed while leaving
	// the operator with an unrecoverable credential (the database holds
	// only the hash). pg_notify is an optimisation — the Resolver's TTL
	// cache (Task 9) is the correctness backstop — so a failed notify costs
	// at most one TTL's worth of staleness, never a lockout. Do not turn
	// this into the error path.
	if _, notifyErr := r.pool.Exec(ctx, `SELECT pg_notify('keys_changed', $1)`, oldKeyID); notifyErr != nil {
		slog.Warn("keys: pg_notify failed after rotate", "keyid", oldKeyID, "error", notifyErr)
	}
	return full, newKey, nil
}
