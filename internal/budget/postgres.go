package budget

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGSnapshotter reads budget spend and pending call IDs from Postgres.
type PGSnapshotter struct{ Pool *pgxpool.Pool }

func NewPGSnapshotter(pool *pgxpool.Pool) *PGSnapshotter {
	return &PGSnapshotter{Pool: pool}
}

func (s *PGSnapshotter) Snapshot(ctx context.Context, q SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return SnapshotResult{}, fmt.Errorf("begin budget snapshot: %w", err)
	}
	defer tx.Rollback(ctx)

	spendSQL := `
		SELECT COALESCE(SUM(CASE
			WHEN e.resolved_cost IS NOT NULL AND lower(e.resolved_cost_currency) = lower($3) THEN e.resolved_cost
			WHEN lower(c.cost_currency) = lower($3) THEN c.cost_reported
		END), 0)
		FROM calls c
		JOIN api_keys k ON k.keyid = c.keyid
		LEFT JOIN call_route_enrichments e ON e.call_id = c.id AND e.call_ts = c.ts
		WHERE k.project = $1 AND c.provider = $2`
	args := []any{q.Project, q.Provider, q.Currency}
	if q.Window.Start != nil {
		args = append(args, *q.Window.Start)
		spendSQL += fmt.Sprintf(" AND c.ts >= $%d", len(args))
	}
	if q.Window.End != nil {
		args = append(args, *q.Window.End)
		spendSQL += fmt.Sprintf(" AND c.ts < $%d", len(args))
	}

	var result SnapshotResult
	err = tx.QueryRow(ctx, spendSQL, args...).Scan(&result.Sum)
	if err != nil {
		return SnapshotResult{}, fmt.Errorf("read budget spend: %w", err)
	}

	// The sum fixes the transaction's view before pending calls are copied.
	refs := pending()
	if len(refs) == 0 {
		return result, nil
	}
	ids := make([]pgtype.UUID, len(refs))
	times := make([]time.Time, len(refs))
	for i, ref := range refs {
		if err := ids[i].Scan(ref.CallID); err != nil {
			return SnapshotResult{}, fmt.Errorf("parse pending call ID: %w", err)
		}
		times[i] = ref.TS
	}
	rows, err := tx.Query(ctx, `
		SELECT c.id::text
		FROM calls c
		JOIN unnest($1::uuid[], $2::timestamptz[]) AS p(id, ts) ON c.id = p.id AND c.ts = p.ts
	`, ids, times)
	if err != nil {
		return SnapshotResult{}, fmt.Errorf("query pending budget calls: %w", err)
	}
	result.Found, err = pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return SnapshotResult{}, fmt.Errorf("read pending budget calls: %w", err)
	}
	return result, nil
}
