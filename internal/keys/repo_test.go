package keys

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/store"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping keys repo integration test")
	}
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return pool
}

// uniqueKeyID returns an 8-character keyid distinct from any produced in
// another run, so tests stay rerun-safe without truncating the table.
func uniqueKeyID(t *testing.T) string {
	t.Helper()
	buf := make([]byte, 4)
	if _, err := rand.Read(buf); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(buf) // 8 hex chars
}

func TestInsertThenGetRoundTripsFields(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)

	exp := time.Now().UTC().Add(48 * time.Hour).Truncate(time.Second)
	k := Key{
		KeyID:        uniqueKeyID(t),
		SecretSHA256: HashSecret("s3cr3t-does-not-matter-for-this-test"),
		Project:      "evolution",
		Providers:    []string{"openrouter", "routerai"},
		Note:         "ci test key",
		ExpiresAt:    &exp,
	}
	if err := repo.Insert(ctx, k); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, k.KeyID) })

	got, err := repo.Get(ctx, k.KeyID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got == nil {
		t.Fatal("Get returned nil for a key that was just inserted")
	}
	if got.KeyID != k.KeyID || got.Project != k.Project {
		t.Errorf("got keyid/project = %q/%q, want %q/%q", got.KeyID, got.Project, k.KeyID, k.Project)
	}
	if !equalHash(got.SecretSHA256, k.SecretSHA256) {
		t.Errorf("stored hash does not round-trip")
	}
	if len(got.Providers) != 2 || got.Providers[0] != "openrouter" || got.Providers[1] != "routerai" {
		t.Errorf("providers = %v, want [openrouter routerai]", got.Providers)
	}
	if got.Note != "ci test key" {
		t.Errorf("note = %q", got.Note)
	}
	if got.ExpiresAt == nil || !got.ExpiresAt.Equal(exp) {
		t.Errorf("expires_at = %v, want %v", got.ExpiresAt, exp)
	}
	if got.RevokedAt != nil {
		t.Errorf("revoked_at should be nil for a freshly issued key, got %v", got.RevokedAt)
	}
	if got.CreatedAt.IsZero() {
		t.Errorf("created_at should be populated")
	}
}

func TestGetReturnsNilNilForMissingKey(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)

	got, err := repo.Get(ctx, uniqueKeyID(t)) // never inserted
	if err != nil {
		t.Fatalf("Get on a missing key must not return an error, got %v", err)
	}
	if got != nil {
		t.Fatalf("Get on a missing key must return nil, got %+v", got)
	}
}

func TestGetReturnsErrorWhenStoreUnreachable(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)
	pool.Close() // simulate an unreachable store: pool is torn down

	got, err := repo.Get(ctx, "anything1")
	if err == nil {
		t.Fatal("Get against a closed pool must return an error, not nil")
	}
	if got != nil {
		t.Fatalf("Get must not return a key alongside an error, got %+v", got)
	}
}

func TestListFiltersByProjectAndRevocation(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)

	project := "list-test-" + uniqueKeyID(t)
	active := Key{KeyID: uniqueKeyID(t), SecretSHA256: HashSecret("a"), Project: project}
	revoked := Key{KeyID: uniqueKeyID(t), SecretSHA256: HashSecret("b"), Project: project}
	other := Key{KeyID: uniqueKeyID(t), SecretSHA256: HashSecret("c"), Project: "other-" + uniqueKeyID(t)}

	for _, k := range []Key{active, revoked, other} {
		if err := repo.Insert(ctx, k); err != nil {
			t.Fatalf("Insert(%s): %v", k.KeyID, err)
		}
		t.Cleanup(func(id string) func() {
			return func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, id) }
		}(k.KeyID))
	}
	if err := repo.Revoke(ctx, revoked.KeyID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}

	activeOnly, err := repo.List(ctx, project, false)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(activeOnly) != 1 || activeOnly[0].KeyID != active.KeyID {
		t.Errorf("List(includeRevoked=false) = %+v, want only %q", activeOnly, active.KeyID)
	}

	withRevoked, err := repo.List(ctx, project, true)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(withRevoked) != 2 {
		t.Errorf("List(includeRevoked=true) returned %d keys, want 2", len(withRevoked))
	}

	all, err := repo.List(ctx, "", true)
	if err != nil {
		t.Fatalf("List(all projects): %v", err)
	}
	seen := map[string]bool{}
	for _, k := range all {
		seen[k.KeyID] = true
	}
	if !seen[other.KeyID] {
		t.Errorf("List with empty project must include keys from other projects too")
	}
}

func TestRevokeIsIdempotentlyRejectedSecondTime(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)

	k := Key{KeyID: uniqueKeyID(t), SecretSHA256: HashSecret("z"), Project: "p"}
	if err := repo.Insert(ctx, k); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, k.KeyID) })

	if err := repo.Revoke(ctx, k.KeyID); err != nil {
		t.Fatalf("first Revoke: %v", err)
	}
	got, err := repo.Get(ctx, k.KeyID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.RevokedAt == nil {
		t.Fatal("revoked_at must be set after Revoke")
	}

	if err := repo.Revoke(ctx, k.KeyID); err == nil {
		t.Error("revoking an already-revoked key must return an error, not silently succeed")
	}

	if err := repo.Revoke(ctx, uniqueKeyID(t)); err == nil {
		t.Error("revoking a key that never existed must return an error")
	}
}

func TestRevokeSendsPgNotify(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)

	listenConn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer listenConn.Release()
	if _, err := listenConn.Exec(ctx, `LISTEN keys_changed`); err != nil {
		t.Fatalf("LISTEN: %v", err)
	}

	k := Key{KeyID: uniqueKeyID(t), SecretSHA256: HashSecret("n"), Project: "p"}
	if err := repo.Insert(ctx, k); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, k.KeyID) })

	if err := repo.Revoke(ctx, k.KeyID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	notification, err := listenConn.Conn().WaitForNotification(waitCtx)
	if err != nil {
		t.Fatalf("WaitForNotification: %v", err)
	}
	if notification.Channel != "keys_changed" || notification.Payload != k.KeyID {
		t.Errorf("notification = %+v, want channel keys_changed payload %q", notification, k.KeyID)
	}
}

func TestRotateNotifiesKeysChanged(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)

	listenConn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer listenConn.Release()
	if _, err := listenConn.Exec(ctx, `LISTEN keys_changed`); err != nil {
		t.Fatalf("LISTEN: %v", err)
	}

	old := Key{KeyID: uniqueKeyID(t), SecretSHA256: HashSecret("r"), Project: "p"}
	if err := repo.Insert(ctx, old); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, old.KeyID) })

	_, newKey, err := repo.Rotate(ctx, old.KeyID)
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, newKey.KeyID) })

	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	notification, err := listenConn.Conn().WaitForNotification(waitCtx)
	if err != nil {
		t.Fatalf("WaitForNotification: %v", err)
	}
	if notification.Channel != "keys_changed" || notification.Payload != old.KeyID {
		t.Errorf("notification = %+v, want channel keys_changed payload %q (the revoked old keyid)", notification, old.KeyID)
	}
}

func TestRotateIssuesNewKeyAndRevokesOldAtomically(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)

	old := Key{
		KeyID:        uniqueKeyID(t),
		SecretSHA256: HashSecret("old-secret"),
		Project:      "rotate-project",
		Providers:    []string{"openrouter"},
		Note:         "before rotation",
	}
	if err := repo.Insert(ctx, old); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, old.KeyID) })

	full, newKey, err := repo.Rotate(ctx, old.KeyID)
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, newKey.KeyID) })

	keyid, secret, ok := Parse(full)
	if !ok || keyid != newKey.KeyID {
		t.Fatalf("Rotate returned an unparseable full key %q", full)
	}
	if !equalHash(newKey.SecretSHA256, HashSecret(secret)) {
		t.Error("returned full key's secret must hash to the stored hash")
	}
	if newKey.Project != old.Project {
		t.Errorf("new key project = %q, want %q (carried over)", newKey.Project, old.Project)
	}
	if len(newKey.Providers) != 1 || newKey.Providers[0] != "openrouter" {
		t.Errorf("new key providers = %v, want [openrouter] (carried over)", newKey.Providers)
	}
	if newKey.KeyID == old.KeyID {
		t.Error("Rotate must mint a fresh keyid, not reuse the old one")
	}

	gotOld, err := repo.Get(ctx, old.KeyID)
	if err != nil {
		t.Fatalf("Get old: %v", err)
	}
	if gotOld == nil || gotOld.RevokedAt == nil {
		t.Error("old key must be revoked after Rotate")
	}

	gotNew, err := repo.Get(ctx, newKey.KeyID)
	if err != nil {
		t.Fatalf("Get new: %v", err)
	}
	if gotNew == nil || gotNew.RevokedAt != nil {
		t.Error("new key must exist and be active after Rotate")
	}
}

func TestRotateFailsWithoutSideEffectsWhenOldKeyMissing(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)

	var before int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM api_keys`).Scan(&before); err != nil {
		t.Fatalf("count before: %v", err)
	}

	missing := uniqueKeyID(t)
	_, _, err := repo.Rotate(ctx, missing)
	if err == nil {
		t.Fatal("Rotate on a nonexistent key must return an error")
	}

	var after int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM api_keys`).Scan(&after); err != nil {
		t.Fatalf("count after: %v", err)
	}
	if after != before {
		t.Errorf("a failed Rotate must not insert anything: row count went %d -> %d", before, after)
	}
}
