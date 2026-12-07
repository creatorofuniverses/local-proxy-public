package enrich

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/config"
)

type PostgresRepository struct {
	pool *pgxpool.Pool
}

func NewPostgresRepository(pool *pgxpool.Pool) *PostgresRepository {
	return &PostgresRepository{pool: pool}
}

type candidate struct {
	callID, router, surface, bodyID string
	callTS                          time.Time
	headerID                        *string
}

func validateRouters(routers []string) error {
	if len(routers) == 0 {
		return errors.New("at least one enrichment router is required")
	}
	seen := make(map[string]struct{}, len(routers))
	for _, router := range routers {
		if _, _, ok := routerDefinition(router); !ok {
			return fmt.Errorf("unsupported enrichment router %q", router)
		}
		if _, exists := seen[router]; exists {
			return fmt.Errorf("duplicate enrichment router %q", router)
		}
		seen[router] = struct{}{}
	}
	return nil
}

func (r *PostgresRepository) MaterializePending(ctx context.Context, routers []string, limit int) (int, error) {
	if err := validateRouters(routers); err != nil {
		return 0, err
	}
	if limit <= 0 {
		return 0, errors.New("materialization limit must be positive")
	}
	return r.materialize(ctx, `
		SELECT id::text, ts, provider, surface, response_header_generation_id, generation_id
		FROM calls
		WHERE route_enrichment_pending AND provider = ANY($1)
		ORDER BY ts, id
		LIMIT $2
		FOR UPDATE SKIP LOCKED`, routers, limit)
}

func (r *PostgresRepository) Backfill(ctx context.Context, routers []string, since time.Time, limit int) (int, error) {
	if err := validateRouters(routers); err != nil {
		return 0, err
	}
	if since.IsZero() {
		return 0, errors.New("backfill start time is required")
	}
	if limit <= 0 {
		return 0, errors.New("backfill limit must be positive")
	}
	return r.materialize(ctx, `
		SELECT c.id::text, c.ts, c.provider, c.surface,
		       c.response_header_generation_id, c.generation_id
		FROM calls c
		WHERE c.ts >= $3
		  AND c.provider = ANY($1)
		  AND NOT EXISTS (
		      SELECT 1 FROM call_route_enrichments e
		      WHERE e.call_id = c.id AND e.call_ts = c.ts
		  )
		  AND (
		      (c.provider = 'openrouter' AND (
		          (c.surface IN ('chat','messages')
		           AND c.response_header_generation_id IS NOT NULL)
		          OR (c.surface = 'chat' AND btrim(c.generation_id) LIKE 'gen-%'
		              AND octet_length(btrim(c.generation_id)) BETWEEN 1 AND 255)
		      ))
		      OR (c.provider IN ('polzaai','alltokens') AND c.surface = 'chat'
		          AND octet_length(btrim(c.generation_id)) BETWEEN 1 AND 255)
		  )
		ORDER BY c.ts, c.id
		LIMIT $2
		FOR UPDATE OF c SKIP LOCKED`, routers, limit, since)
}

func (r *PostgresRepository) materialize(ctx context.Context, query string, args ...any) (int, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.callID, &c.callTS, &c.router, &c.surface, &c.headerID, &c.bodyID); err != nil {
			rows.Close()
			return 0, err
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	for _, c := range candidates {
		header := ""
		if c.headerID != nil {
			header = *c.headerID
		}
		lookupID, ok := SelectLookupID(c.router, c.surface, header, c.bodyID)
		if !ok {
			return 0, fmt.Errorf("pending call %s has no valid lookup id", c.callID)
		}
		lookupSource, version, _ := routerDefinition(c.router)
		if _, err := tx.Exec(ctx, `
			INSERT INTO call_route_enrichments (
				call_id, call_ts, router, lookup_generation_id, lookup_id_source,
				lookup_source, lookup_version
			) VALUES ($1::uuid, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (call_id, call_ts) DO NOTHING`,
			c.callID, c.callTS, c.router, lookupID.Value, lookupID.Source, lookupSource, version); err != nil {
			return 0, err
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(
			SELECT 1 FROM call_route_enrichments WHERE call_id=$1::uuid AND call_ts=$2
		)`, c.callID, c.callTS).Scan(&exists); err != nil {
			return 0, err
		}
		if !exists {
			return 0, fmt.Errorf("materialized job %s is not visible", c.callID)
		}
		if _, err := tx.Exec(ctx, `UPDATE calls SET route_enrichment_pending=false
			WHERE id=$1::uuid AND ts=$2`, c.callID, c.callTS); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(candidates), nil
}

// callLabelSQL resolves a job's upstream key label from its call row by
// primary key; a pruned call row reads as the default label. Format with the
// job table alias and the placeholder number bound to config.DefaultKeyLabel.
// Claim resolves labels only for the rows it picked (in RETURNING) and, while
// credentials are suppressed, per candidate row: never by joining calls before
// LIMIT, which made PostgreSQL sequentially scan every retained partition.
const callLabelSQL = `COALESCE((SELECT c.upstream_key_label FROM calls c
		WHERE c.id=%[1]s.call_id AND c.ts=%[1]s.call_ts), $%[2]d::text)`

func (r *PostgresRepository) Claim(ctx context.Context, versions map[string]int16, suppressed []Credential, limit int, lease time.Duration) ([]Job, error) {
	if len(versions) == 0 {
		return nil, errors.New("at least one adapter version is required")
	}
	if limit <= 0 || lease <= 0 {
		return nil, errors.New("claim limit and lease must be positive")
	}
	routers := make([]string, 0, len(versions))
	for router, version := range versions {
		if _, _, ok := routerDefinition(router); !ok || version <= 0 {
			return nil, fmt.Errorf("invalid adapter version for router %q", router)
		}
		routers = append(routers, router)
	}
	// Stable SQL and argument ordering also makes concurrent behavior easier
	// to inspect in PostgreSQL logs.
	slicesSort(routers)
	args := make([]any, 0, len(routers)*2+2)
	values := make([]string, 0, len(routers))
	for i, router := range routers {
		base := i*2 + 1
		values = append(values, fmt.Sprintf("($%d::text, $%d::smallint)", base, base+1))
		args = append(args, router, versions[router])
	}
	defaultArg := len(args) + 1
	args = append(args, config.DefaultKeyLabel)
	suppressClause := ""
	if len(suppressed) > 0 {
		pairs := make([]string, 0, len(suppressed))
		for _, c := range suppressed {
			base := len(args) + 1
			pairs = append(pairs, fmt.Sprintf("($%d::text, $%d::text)", base, base+1))
			args = append(args, c.Router, c.Label)
		}
		// A correlated scalar lookup, not a join: the planner must not
		// hash-join every retained calls partition just to filter labels.
		suppressClause = fmt.Sprintf("AND (e.router, %s) NOT IN (%s)",
			fmt.Sprintf(callLabelSQL, "e", defaultArg), strings.Join(pairs, ","))
	}
	limitArg := len(args) + 1
	leaseArg := len(args) + 2
	args = append(args, limit, lease.Seconds())
	query := fmt.Sprintf(`
		WITH supported(router, version) AS (VALUES %s),
		picked AS (
			SELECT e.call_id, e.call_ts, s.version
			FROM call_route_enrichments e
			JOIN supported s ON s.router=e.router
			WHERE e.lookup_version <= s.version
			  AND (
			      (e.status IN ('pending','retry') AND e.next_attempt_at <= clock_timestamp())
			      OR (e.status='in_progress' AND e.lease_until <= clock_timestamp())
			  )
			  %s
			ORDER BY COALESCE(e.lease_until, e.next_attempt_at), e.call_ts, e.call_id
			LIMIT $%d
			FOR UPDATE OF e SKIP LOCKED
		)
		UPDATE call_route_enrichments e
		SET status='in_progress', claim_token=gen_random_uuid(),
		    lease_until=clock_timestamp()+($%d * interval '1 second'),
		    lookup_version=GREATEST(e.lookup_version, picked.version),
		    epoch_started_at=COALESCE(e.epoch_started_at, clock_timestamp()),
		    epoch_try_count=e.epoch_try_count+1,
		    total_try_count=e.total_try_count+1,
		    last_attempt_at=clock_timestamp(), updated_at=clock_timestamp()
		FROM picked
		WHERE e.call_id=picked.call_id AND e.call_ts=picked.call_ts
		RETURNING e.call_id::text, e.call_ts, e.router, %s,
		          e.lookup_generation_id, e.lookup_id_source, e.lookup_source, e.lookup_version,
		          e.attempt_epoch, e.epoch_try_count, e.total_try_count,
		          e.epoch_started_at, e.claim_token::text`,
		strings.Join(values, ","), suppressClause, limitArg, leaseArg,
		fmt.Sprintf(callLabelSQL, "e", defaultArg))

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := make([]Job, 0, limit)
	for rows.Next() {
		var job Job
		if err := rows.Scan(&job.CallID, &job.CallTS, &job.Router, &job.UpstreamKeyLabel, &job.LookupGenerationID,
			&job.LookupIDSource, &job.LookupSource, &job.LookupVersion,
			&job.AttemptEpoch, &job.EpochTryCount, &job.TotalTryCount,
			&job.EpochStartedAt, &job.ClaimToken); err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (r *PostgresRepository) Complete(ctx context.Context, job Job, result Result) (bool, error) {
	if strings.TrimSpace(result.Provider) == "" {
		return false, errors.New("completed enrichment requires provider")
	}
	if (result.Cost == nil) != (result.CostCurrency == "") {
		return false, errors.New("cost and currency must be provided together")
	}
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `
		UPDATE call_route_enrichments SET
			status='complete', claim_token=NULL, lease_until=NULL,
			resolved_upstream_provider=$4,
			resolved_response_model=NULLIF($5,''),
			resolved_native_finish_reason=NULLIF($6,''),
			resolved_prompt_tokens=$7, resolved_completion_tokens=$8,
			resolved_reasoning_tokens=$9, resolved_cached_tokens=$10,
			resolved_cost=$11, resolved_cost_currency=NULLIF($12,''),
			reported_attempt_count=$13, last_error_class=NULL,
			completed_at=clock_timestamp(), updated_at=clock_timestamp()
		WHERE call_id=$1::uuid AND call_ts=$2 AND status='in_progress' AND claim_token=$3::uuid`,
		job.CallID, job.CallTS, job.ClaimToken, strings.TrimSpace(result.Provider),
		strings.TrimSpace(result.Model), strings.TrimSpace(result.NativeFinishReason),
		result.PromptTokens, result.CompletionTokens, result.ReasoningTokens,
		result.CachedTokens, result.Cost, result.CostCurrency, result.ReportedAttemptCount)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		if err := tx.Commit(ctx); err != nil {
			return false, err
		}
		return false, nil
	}
	if _, err := tx.Exec(ctx, `DELETE FROM call_route_attempts WHERE call_id=$1::uuid AND call_ts=$2`, job.CallID, job.CallTS); err != nil {
		return false, err
	}
	for i, attempt := range result.Attempts {
		if strings.TrimSpace(attempt.Provider) == "" {
			return false, fmt.Errorf("provider attempt %d has no provider", i+1)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO call_route_attempts
			(call_id, call_ts, attempt_no, provider_name, model, http_status)
			VALUES ($1::uuid, $2, $3, $4, NULLIF($5,''), $6)`,
			job.CallID, job.CallTS, i+1, strings.TrimSpace(attempt.Provider), strings.TrimSpace(attempt.Model), attempt.HTTPStatus); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func (r *PostgresRepository) Retry(ctx context.Context, job Job, failure Failure, now time.Time, terminal bool) (bool, error) {
	if !validErrorClass(failure.Class) {
		return false, fmt.Errorf("invalid enrichment error class %q", failure.Class)
	}
	if now.IsZero() || failure.RetryAfter < 0 {
		return false, errors.New("retry time must be set and delay nonnegative")
	}
	status := StatusRetry
	if terminal {
		status = StatusTerminal
	}
	tag, err := r.pool.Exec(ctx, `UPDATE call_route_enrichments SET
		status=$4, claim_token=NULL, lease_until=NULL, next_attempt_at=$5,
		last_error_class=$6, updated_at=clock_timestamp()
		WHERE call_id=$1::uuid AND call_ts=$2 AND status='in_progress' AND claim_token=$3::uuid`,
		job.CallID, job.CallTS, job.ClaimToken, status, now.Add(failure.RetryAfter), string(failure.Class))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (r *PostgresRepository) RequeueTerminal(ctx context.Context, filter RequeueFilter) (int64, error) {
	if _, _, ok := routerDefinition(filter.Router); !ok {
		return 0, fmt.Errorf("unsupported enrichment router %q", filter.Router)
	}
	args := []any{filter.Router}
	where := "status='terminal' AND router=$1"
	if filter.ErrorClass != "" {
		if !validErrorClass(filter.ErrorClass) {
			return 0, fmt.Errorf("invalid enrichment error class %q", filter.ErrorClass)
		}
		args = append(args, string(filter.ErrorClass))
		where += fmt.Sprintf(" AND last_error_class=$%d", len(args))
	}
	if !filter.Since.IsZero() {
		args = append(args, filter.Since)
		where += fmt.Sprintf(" AND updated_at >= $%d", len(args))
	}
	query := fmt.Sprintf(`WITH reset AS (
		UPDATE call_route_enrichments SET
			status='pending', claim_token=NULL, lease_until=NULL,
			resolved_upstream_provider=NULL, resolved_response_model=NULL,
			resolved_native_finish_reason=NULL, resolved_prompt_tokens=NULL,
			resolved_completion_tokens=NULL, resolved_reasoning_tokens=NULL,
			resolved_cached_tokens=NULL, resolved_cost=NULL,
			resolved_cost_currency=NULL, reported_attempt_count=NULL,
			attempt_epoch=attempt_epoch+1, epoch_try_count=0,
			epoch_started_at=NULL, next_attempt_at=clock_timestamp(),
			last_attempt_at=NULL, completed_at=NULL, last_error_class=NULL,
			updated_at=clock_timestamp()
		WHERE %s
		RETURNING call_id, call_ts
	), removed_attempts AS (
		DELETE FROM call_route_attempts a USING reset r
		WHERE a.call_id=r.call_id AND a.call_ts=r.call_ts
	)
	SELECT count(*) FROM reset`, where)
	var count int64
	if err := r.pool.QueryRow(ctx, query, args...).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func (r *PostgresRepository) DeleteOrphans(ctx context.Context, limit int) (int64, error) {
	if limit <= 0 {
		return 0, errors.New("orphan cleanup limit must be positive")
	}
	var count int64
	err := r.pool.QueryRow(ctx, `WITH victims AS (
		SELECT e.call_id, e.call_ts
		FROM call_route_enrichments e
		WHERE NOT EXISTS (SELECT 1 FROM calls c WHERE c.id=e.call_id AND c.ts=e.call_ts)
		ORDER BY e.call_ts, e.call_id
		LIMIT $1
	), deleted AS (
		DELETE FROM call_route_enrichments e USING victims v
		WHERE e.call_id=v.call_id AND e.call_ts=v.call_ts
		RETURNING 1
	)
	SELECT count(*) FROM deleted`, limit).Scan(&count)
	return count, err
}

func slicesSort(values []string) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}
