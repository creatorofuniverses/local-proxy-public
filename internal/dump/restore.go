package dump

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"local-proxy/internal/store"
)

// ErrTargetNotEmpty is Restore's refusal of a database that already has a
// schema (schema_migrations or one of the dumped tables): a restore never
// mixes with live data.
var ErrTargetNotEmpty = errors.New("target database is not empty: restore only into a database that was never migrated")

// maxManifest bounds manifest.json, which is read into memory.
const maxManifest = 16 << 20

// Restore loads an archive written by Dump into pool's database, which must
// be empty, in one transaction: it applies the migrations up to the dump's
// level, creates the partitions, copies every table in, checks each row
// count against the manifest, applies the migrations this binary has beyond
// the dump's, and commits. Any failure rolls back, leaving the target as
// empty as it was.
//
// The manifest comes last in the archive, so the table entries are first
// spooled to files under os.TempDir(), removed before Restore returns.
func Restore(ctx context.Context, pool *pgxpool.Pool, r io.Reader) (Manifest, error) {
	m, files, err := readArchive(r)
	defer func() {
		for _, sp := range files {
			sp.Close()
		}
	}()
	if err != nil {
		return Manifest{}, err
	}
	if err := checkManifest(m, files); err != nil {
		return Manifest{}, err
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return Manifest{}, fmt.Errorf("restore: begin: %w", err)
	}
	defer tx.Rollback(ctx)
	// Taken first: a Migrate racing the restore would otherwise create the
	// schema between the emptiness check and MigrateTx.
	if err := store.LockMigrationsTx(ctx, tx); err != nil {
		return Manifest{}, fmt.Errorf("restore: %w", err)
	}
	if err := pinCopyFormat(ctx, tx); err != nil {
		return Manifest{}, fmt.Errorf("restore: %w", err)
	}
	if err := checkEmpty(ctx, tx, m); err != nil {
		return Manifest{}, err
	}
	level := slices.Max(m.Migrations)
	if err := store.MigrateTx(ctx, tx, level); err != nil {
		return Manifest{}, fmt.Errorf("restore: migrate to %s: %w", level, err)
	}
	applied, err := queryStrings(ctx, tx, `SELECT version FROM schema_migrations ORDER BY version`)
	if err != nil {
		return Manifest{}, fmt.Errorf("restore: %w", err)
	}
	if !slices.Equal(applied, m.Migrations) {
		return Manifest{}, fmt.Errorf("restore: the dump's migrations %v differ from this binary's up to %s (%v)",
			m.Migrations, level, applied)
	}
	for _, t := range m.Tables {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`,
			pgx.Identifier{"public", t.Name}.Sanitize()).Scan(&exists); err != nil {
			return Manifest{}, fmt.Errorf("restore: %w", err)
		}
		if !exists {
			return Manifest{}, fmt.Errorf("restore: table %s is not created by migrations up to %s", t.Name, level)
		}
	}
	for _, p := range m.Partitions {
		month, _ := time.Parse("2006_01", p) // checked by checkManifest
		if err := store.EnsurePartitionTx(ctx, tx, month); err != nil {
			return Manifest{}, fmt.Errorf("restore: partition %s: %w", p, err)
		}
	}
	for _, t := range m.Tables {
		if err := copyIn(ctx, tx, t, files[t.File]); err != nil {
			return Manifest{}, err
		}
	}
	for _, t := range m.Tables {
		var n int64
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+pgx.Identifier{"public", t.Name}.Sanitize()).Scan(&n); err != nil {
			return Manifest{}, fmt.Errorf("restore: count %s: %w", t.Name, err)
		}
		if n != t.Rows {
			return Manifest{}, fmt.Errorf("restore: %s has %d rows, the manifest says %d", t.Name, n, t.Rows)
		}
	}
	if err := store.MigrateTx(ctx, tx, ""); err != nil {
		return Manifest{}, fmt.Errorf("restore: migrate past the dump: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Manifest{}, fmt.Errorf("restore: commit: %w", err)
	}
	return m, nil
}

// readArchive reads the manifest and spools every .copy entry. The caller
// closes the returned spools, also on error.
func readArchive(r io.Reader) (Manifest, map[string]*spool, error) {
	files := map[string]*spool{}
	gz, err := gzip.NewReader(r)
	if err != nil {
		return Manifest{}, files, fmt.Errorf("restore: not a dump archive: %w", err)
	}
	tr := tar.NewReader(gz)
	var m Manifest
	seenManifest := false
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return Manifest{}, files, fmt.Errorf("restore: read archive: %w", err)
		}
		if h.Typeflag != tar.TypeReg {
			return Manifest{}, files, fmt.Errorf("restore: archive entry %q is not a regular file", h.Name)
		}
		switch {
		case h.Name == manifestName:
			if seenManifest {
				return Manifest{}, files, fmt.Errorf("restore: archive has two %s", manifestName)
			}
			seenManifest = true
			dec := json.NewDecoder(io.LimitReader(tr, maxManifest))
			if err := dec.Decode(&m); err != nil {
				return Manifest{}, files, fmt.Errorf("restore: %s: %w", manifestName, err)
			}
		case strings.HasSuffix(h.Name, ".copy"):
			if files[h.Name] != nil {
				return Manifest{}, files, fmt.Errorf("restore: archive has two %s", h.Name)
			}
			sp, err := newSpool()
			if err != nil {
				return Manifest{}, files, err
			}
			files[h.Name] = sp
			if _, err := io.Copy(sp, tr); err != nil {
				return Manifest{}, files, fmt.Errorf("restore: read %s: %w", h.Name, err)
			}
		default:
			return Manifest{}, files, fmt.Errorf("restore: unexpected archive entry %q", h.Name)
		}
	}
	// The tar ends before the gzip stream does, and gzip checks its CRC-32
	// and length only at its own end: read it there, so a corrupted archive
	// is refused before any database work. After the tar's end-of-archive
	// blocks only zero padding may follow; data after the gzip stream fails
	// as a bad gzip header.
	if err := drainZeros(gz); err != nil {
		return Manifest{}, files, fmt.Errorf("restore: verify archive: %w", err)
	}
	if !seenManifest {
		return Manifest{}, files, fmt.Errorf("restore: archive has no %s", manifestName)
	}
	return m, files, nil
}

// drainZeros reads r to EOF and fails on the first non-zero byte.
func drainZeros(r io.Reader) error {
	buf := make([]byte, 32<<10)
	for {
		n, err := r.Read(buf)
		for _, b := range buf[:n] {
			if b != 0 {
				return errors.New("data after the end of the tar archive")
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// checkManifest refuses a manifest Restore cannot apply as a whole.
func checkManifest(m Manifest, files map[string]*spool) error {
	if m.Format != FormatVersion {
		return fmt.Errorf("restore: dump format %d, this binary reads format %d", m.Format, FormatVersion)
	}
	if len(m.Migrations) == 0 {
		return errors.New("restore: the manifest lists no migrations")
	}
	for _, p := range m.Partitions {
		if _, err := time.Parse("2006_01", p); err != nil {
			return fmt.Errorf("restore: manifest partition %q: %w", p, err)
		}
	}
	used := map[string]bool{}
	for _, t := range m.Tables {
		if files[t.File] == nil {
			return fmt.Errorf("restore: table %s: archive has no %s", t.Name, t.File)
		}
		if used[t.File] {
			return fmt.Errorf("restore: two tables share %s", t.File)
		}
		used[t.File] = true
		if len(t.Columns) == 0 {
			return fmt.Errorf("restore: table %s has no columns in the manifest", t.Name)
		}
	}
	for name := range files {
		if !used[name] {
			return fmt.Errorf("restore: archive entry %s is not in the manifest", name)
		}
	}
	return nil
}

// checkEmpty returns ErrTargetNotEmpty when the target has schema_migrations
// or any of the manifest's tables.
func checkEmpty(ctx context.Context, tx pgx.Tx, m Manifest) error {
	names := []string{"schema_migrations"}
	for _, t := range m.Tables {
		names = append(names, t.Name)
	}
	for _, n := range names {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`,
			pgx.Identifier{"public", n}.Sanitize()).Scan(&exists); err != nil {
			return fmt.Errorf("restore: check target: %w", err)
		}
		if exists {
			return fmt.Errorf("restore: %w (it has table %s)", ErrTargetNotEmpty, n)
		}
	}
	return nil
}

func copyIn(ctx context.Context, tx pgx.Tx, t Table, sp *spool) error {
	r, err := sp.Reader()
	if err != nil {
		return err
	}
	sql := fmt.Sprintf("COPY %s (%s) FROM STDIN", pgx.Identifier{"public", t.Name}.Sanitize(), columnList(t.Columns))
	if _, err := tx.Conn().PgConn().CopyFrom(ctx, r, sql); err != nil {
		return fmt.Errorf("restore: copy %s: %w", t.Name, err)
	}
	return nil
}
