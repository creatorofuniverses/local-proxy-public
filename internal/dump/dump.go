// Package dump writes a database's application tables to one tar.gz
// archive taken from a single snapshot, and restores such an archive into
// an empty database in one transaction.
//
// The archive holds one <table>.copy entry per table (Postgres COPY text
// format) and manifest.json, written last. schema_migrations is not a
// dumped table: the manifest lists the applied migrations, and a restore
// replays them.
package dump

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// FormatVersion is the archive layout Dump writes and Restore accepts.
const FormatVersion = 1

const manifestName = "manifest.json"

// Manifest describes an archive.
type Manifest struct {
	Format     int       `json:"format"`
	Host       string    `json:"host"`
	CreatedAt  time.Time `json:"created_at"`
	Migrations []string  `json:"migrations"`
	// Partitions are the months of calls' partitions, as "2006_01".
	Partitions []string `json:"partitions"`
	// Tables are in restore order, parents first.
	Tables []Table `json:"tables"`
}

// Table is one dumped table: its columns in COPY order, its row count in
// the snapshot and its archive entry.
type Table struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Rows    int64    `json:"rows"`
	File    string   `json:"file"`
}

// Tables is the dump order of the tables this binary knows, parents first.
// Dump reads the table set from the catalog: a table missing from it (an
// older schema) is skipped, and one not listed here is dumped after these,
// still after every table it references.
var Tables = []string{"api_keys", "calls", "call_route_enrichments", "call_route_attempts", "proxy_health"}

// Dump writes every application table of pool's database (the non-partition
// tables of schema public except schema_migrations) to w as a tar.gz
// archive, all read in one REPEATABLE READ, READ ONLY, DEFERRABLE
// transaction, so the archive is one consistent snapshot while writers keep
// going. host names the source in the manifest.
func Dump(ctx context.Context, pool *pgxpool.Pool, w io.Writer, host string) (Manifest, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly, DeferrableMode: pgx.Deferrable,
	})
	if err != nil {
		return Manifest{}, fmt.Errorf("dump: begin: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := pinCopyFormat(ctx, tx); err != nil {
		return Manifest{}, fmt.Errorf("dump: %w", err)
	}

	m := Manifest{Format: FormatVersion, Host: host, CreatedAt: time.Now().UTC().Truncate(time.Second)}
	if m.Migrations, err = queryStrings(ctx, tx, `SELECT version FROM schema_migrations ORDER BY version`); err != nil {
		return Manifest{}, fmt.Errorf("dump: read schema_migrations: %w", err)
	}
	if len(m.Migrations) == 0 {
		return Manifest{}, errors.New("dump: schema_migrations is empty: the database was never migrated")
	}
	if m.Partitions, err = partitionMonths(ctx, tx); err != nil {
		return Manifest{}, err
	}
	names, err := tableOrder(ctx, tx)
	if err != nil {
		return Manifest{}, err
	}

	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	for _, name := range names {
		t, err := dumpTable(ctx, tx, tw, name, m.CreatedAt)
		if err != nil {
			return Manifest{}, err
		}
		m.Tables = append(m.Tables, t)
	}
	body, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return Manifest{}, err
	}
	if err := writeEntry(tw, manifestName, int64(len(body)), m.CreatedAt, strings.NewReader(string(body))); err != nil {
		return Manifest{}, err
	}
	if err := tw.Close(); err != nil {
		return Manifest{}, fmt.Errorf("dump: %w", err)
	}
	if err := gz.Close(); err != nil {
		return Manifest{}, fmt.Errorf("dump: %w", err)
	}
	return m, nil
}

// dumpTable copies one table into the archive entry <name>.copy. The COPY
// stream is spooled first: a tar header needs the entry's size.
func dumpTable(ctx context.Context, tx pgx.Tx, tw *tar.Writer, name string, mtime time.Time) (Table, error) {
	cols, err := queryStrings(ctx, tx, `SELECT column_name FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = $1 AND is_generated = 'NEVER'
		ORDER BY ordinal_position`, name)
	if err != nil {
		return Table{}, fmt.Errorf("dump: columns of %s: %w", name, err)
	}
	if len(cols) == 0 {
		return Table{}, fmt.Errorf("dump: table %s has no columns", name)
	}
	sp, err := newSpool()
	if err != nil {
		return Table{}, err
	}
	defer sp.Close()
	sql := fmt.Sprintf("COPY (SELECT %s FROM %s) TO STDOUT", columnList(cols), pgx.Identifier{"public", name}.Sanitize())
	tag, err := tx.Conn().PgConn().CopyTo(ctx, sp, sql)
	if err != nil {
		return Table{}, fmt.Errorf("dump: copy %s: %w", name, err)
	}
	r, err := sp.Reader()
	if err != nil {
		return Table{}, err
	}
	file := name + ".copy"
	if err := writeEntry(tw, file, sp.Size(), mtime, r); err != nil {
		return Table{}, err
	}
	return Table{Name: name, Columns: cols, Rows: tag.RowsAffected(), File: file}, nil
}

func writeEntry(tw *tar.Writer, name string, size int64, mtime time.Time, r io.Reader) error {
	if err := tw.WriteHeader(&tar.Header{
		Name: name, Mode: 0o600, Size: size, ModTime: mtime, Typeflag: tar.TypeReg, Format: tar.FormatPAX,
	}); err != nil {
		return fmt.Errorf("dump: %s: %w", name, err)
	}
	if _, err := io.Copy(tw, r); err != nil {
		return fmt.Errorf("dump: %s: %w", name, err)
	}
	return nil
}

var partitionName = regexp.MustCompile(`^calls_(\d{4}_\d{2})$`)

// partitionMonths lists the months of calls' partitions. A partition not
// named calls_YYYY_MM is an error: a restore could not recreate it.
func partitionMonths(ctx context.Context, tx pgx.Tx) ([]string, error) {
	names, err := queryStrings(ctx, tx, `SELECT c.relname FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'public.calls'::regclass ORDER BY c.relname`)
	if err != nil {
		return nil, fmt.Errorf("dump: list partitions: %w", err)
	}
	months := make([]string, 0, len(names))
	for _, n := range names {
		sub := partitionName.FindStringSubmatch(n)
		if sub == nil {
			return nil, fmt.Errorf("dump: calls partition %q is not named calls_YYYY_MM", n)
		}
		if _, err := time.Parse("2006_01", sub[1]); err != nil {
			return nil, fmt.Errorf("dump: calls partition %q: %w", n, err)
		}
		months = append(months, sub[1])
	}
	return months, nil
}

// tableOrder lists the tables to dump, every table after the tables its
// foreign keys reference; among tables free to go, those in Tables come
// first in that order, then the others by name.
func tableOrder(ctx context.Context, tx pgx.Tx) ([]string, error) {
	names, err := queryStrings(ctx, tx, `SELECT c.relname FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition
		  AND c.relname <> 'schema_migrations'`)
	if err != nil {
		return nil, fmt.Errorf("dump: list tables: %w", err)
	}
	rows, err := tx.Query(ctx, `SELECT ch.relname, pa.relname FROM pg_constraint k
		JOIN pg_class ch ON ch.oid = k.conrelid
		JOIN pg_namespace chn ON chn.oid = ch.relnamespace
		JOIN pg_class pa ON pa.oid = k.confrelid
		WHERE k.contype = 'f' AND chn.nspname = 'public'`)
	if err != nil {
		return nil, fmt.Errorf("dump: list foreign keys: %w", err)
	}
	edges, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) ([2]string, error) {
		var e [2]string
		return e, r.Scan(&e[0], &e[1])
	})
	if err != nil {
		return nil, fmt.Errorf("dump: list foreign keys: %w", err)
	}
	return orderTables(names, edges)
}

// orderTables sorts names parents first by the {child, parent} edges
// (edges naming a table outside names, such as a partition, and
// self-references are ignored), preferring Tables' order, then the name.
func orderTables(names []string, edges [][2]string) ([]string, error) {
	in := map[string]bool{}
	for _, n := range names {
		in[n] = true
	}
	parents := map[string]map[string]bool{}
	for _, e := range edges {
		child, parent := e[0], e[1]
		if child == parent || !in[child] || !in[parent] {
			continue
		}
		if parents[child] == nil {
			parents[child] = map[string]bool{}
		}
		parents[child][parent] = true
	}
	rank := func(n string) int {
		if i := slices.Index(Tables, n); i >= 0 {
			return i
		}
		return len(Tables)
	}
	pending := slices.Clone(names)
	slices.SortFunc(pending, func(a, b string) int {
		if ra, rb := rank(a), rank(b); ra != rb {
			return ra - rb
		}
		return strings.Compare(a, b)
	})
	done := map[string]bool{}
	out := make([]string, 0, len(names))
	for len(pending) > 0 {
		i := slices.IndexFunc(pending, func(n string) bool {
			for p := range parents[n] {
				if !done[p] {
					return false
				}
			}
			return true
		})
		if i < 0 {
			return nil, fmt.Errorf("dump: foreign keys form a cycle among %v", pending)
		}
		done[pending[i]] = true
		out = append(out, pending[i])
		pending = slices.Delete(pending, i, i+1)
	}
	return out, nil
}

// copyFormatSettings pin how COPY writes and reads timestamps, intervals
// and floats for the rest of a transaction, so the text a dump holds does
// not depend on the server's or the session's settings (a DateStyle of
// "SQL, DMY" would otherwise write 10/08/2026, which an MDY restore reads as
// 8 October).
var copyFormatSettings = []string{
	`SET LOCAL DateStyle = 'ISO'`,
	`SET LOCAL IntervalStyle = 'postgres'`,
	`SET LOCAL extra_float_digits = 3`,
}

func pinCopyFormat(ctx context.Context, tx pgx.Tx) error {
	for _, s := range copyFormatSettings {
		if _, err := tx.Exec(ctx, s); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

func columnList(cols []string) string {
	q := make([]string, len(cols))
	for i, c := range cols {
		q[i] = pgx.Identifier{c}.Sanitize()
	}
	return strings.Join(q, ", ")
}

func queryStrings(ctx context.Context, tx pgx.Tx, sql string, args ...any) ([]string, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// spool holds one COPY stream gzip-compressed in an unlinked file under
// os.TempDir(), so a large table costs its compressed size there and
// nothing is left behind, even after a crash.
type spool struct {
	f        *os.File
	gz       *gzip.Writer
	n        int64
	unlinked bool // the file was removed while open
}

func newSpool() (*spool, error) {
	f, err := os.CreateTemp("", "lp-dump-*.copy.gz")
	if err != nil {
		return nil, fmt.Errorf("dump: spool: %w", err)
	}
	// The open descriptor keeps the data; where an open file cannot be
	// removed, Close removes it.
	unlinked := os.Remove(f.Name()) == nil
	gz, _ := gzip.NewWriterLevel(f, gzip.BestSpeed)
	return &spool{f: f, gz: gz, unlinked: unlinked}, nil
}

func (s *spool) Write(p []byte) (int, error) {
	n, err := s.gz.Write(p)
	s.n += int64(n)
	return n, err
}

// Size is the uncompressed size written so far.
func (s *spool) Size() int64 { return s.n }

// Reader finishes writing and reads the stream back from the start.
func (s *spool) Reader() (io.Reader, error) {
	if err := s.gz.Close(); err != nil {
		return nil, fmt.Errorf("dump: spool: %w", err)
	}
	if _, err := s.f.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("dump: spool: %w", err)
	}
	r, err := gzip.NewReader(s.f)
	if err != nil {
		return nil, fmt.Errorf("dump: spool: %w", err)
	}
	return r, nil
}

func (s *spool) Close() error {
	err := s.f.Close()
	if !s.unlinked {
		if rerr := os.Remove(s.f.Name()); err == nil {
			err = rerr
		}
	}
	return err
}
