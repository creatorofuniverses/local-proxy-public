package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/keys"
	"local-proxy/internal/store"
)

const keysUsage = `usage: proxy keys <issue|list|revoke|rotate> [flags]

  issue   --project NAME [--providers a,b,c] [--note TEXT] [--expires 720h]
  list    [--project NAME] [--all]
  revoke  <keyid>
  rotate  <keyid>

All subcommands need a database connection: pass --database-url or set the
DATABASE_URL environment variable.
`

func runKeys(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Print(keysUsage)
		return nil
	}
	switch args[0] {
	case "issue":
		return runKeysIssueCmd(ctx, args[1:])
	case "list":
		return runKeysListCmd(ctx, args[1:])
	case "revoke":
		return runKeysRevokeCmd(ctx, args[1:])
	case "rotate":
		return runKeysRotateCmd(ctx, args[1:])
	default:
		fmt.Print(keysUsage)
		return fmt.Errorf("keys: unknown subcommand %q", args[0])
	}
}

// openRepo resolves the database URL (flag wins over DATABASE_URL),
// connects, applies migrations (idempotent — safe to run on every
// invocation), and returns a ready-to-use Repo plus a close func.
func openRepo(ctx context.Context, dbURL string) (*keys.Repo, func(), error) {
	if dbURL == "" {
		dbURL = os.Getenv("DATABASE_URL")
	}
	if dbURL == "" {
		return nil, nil, errors.New("no database URL: pass --database-url or set DATABASE_URL")
	}
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return nil, nil, fmt.Errorf("connect: %w", err)
	}
	if err := store.Migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("migrate: %w", err)
	}
	return keys.NewRepo(pool), pool.Close, nil
}

func splitProviders(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func runKeysIssueCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("keys issue", flag.ContinueOnError)
	project := fs.String("project", "", "project this key belongs to (required)")
	providersFlag := fs.String("providers", "", "comma-separated providers this key may call (empty = all)")
	note := fs.String("note", "", "free-text note, e.g. who this key is for")
	expires := fs.Duration("expires", 0, "expire after this duration, e.g. 720h (0 = never)")
	dbURL := fs.String("database-url", "", "postgres connection string (default: $DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *project == "" {
		return errors.New("keys issue: --project is required")
	}

	repo, closeFn, err := openRepo(ctx, *dbURL)
	if err != nil {
		return err
	}
	defer closeFn()

	return runKeysIssue(ctx, repo, *project, splitProviders(*providersFlag), *note, *expires)
}

// runKeysIssue does the actual work of `keys issue`, separated from flag
// parsing so it is easy to call from rotate/tests without re-parsing flags.
func runKeysIssue(ctx context.Context, repo *keys.Repo, project string, providers []string, note string, expires time.Duration) error {
	full, k, err := keys.Generate(project, providers)
	if err != nil {
		return err
	}
	k.Note = note
	if expires > 0 {
		exp := time.Now().UTC().Add(expires)
		k.ExpiresAt = &exp
	}
	if err := repo.Insert(ctx, k); err != nil {
		return err
	}

	providerLabel := "all"
	if len(providers) > 0 {
		providerLabel = strings.Join(providers, ",")
	}
	fmt.Printf("key issued: keyid=%s project=%q providers=%s\n", k.KeyID, project, providerLabel)
	fmt.Printf("\n  %s\n\n", full)
	fmt.Println("This key is shown once. Save it now — it cannot be recovered later.")
	return nil
}

func runKeysListCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("keys list", flag.ContinueOnError)
	project := fs.String("project", "", "only list keys for this project (default: all projects)")
	all := fs.Bool("all", false, "include revoked keys")
	dbURL := fs.String("database-url", "", "postgres connection string (default: $DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	repo, closeFn, err := openRepo(ctx, *dbURL)
	if err != nil {
		return err
	}
	defer closeFn()

	list, err := repo.List(ctx, *project, *all)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		fmt.Println("no keys found")
		return nil
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "KEYID\tPROJECT\tPROVIDERS\tSTATUS\tNOTE\tCREATED\tEXPIRES")
	now := time.Now()
	for _, k := range list {
		status := "active"
		switch {
		case k.RevokedAt != nil:
			status = "revoked"
		case k.ExpiresAt != nil && k.ExpiresAt.Before(now):
			status = "expired"
		}
		providers := "all"
		if len(k.Providers) > 0 {
			providers = strings.Join(k.Providers, ",")
		}
		expires := "never"
		if k.ExpiresAt != nil {
			expires = k.ExpiresAt.Format(time.RFC3339)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			k.KeyID, k.Project, providers, status, k.Note,
			k.CreatedAt.Format(time.RFC3339), expires)
	}
	return tw.Flush()
}

func runKeysRevokeCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("keys revoke", flag.ContinueOnError)
	dbURL := fs.String("database-url", "", "postgres connection string (default: $DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("keys revoke: usage: proxy keys revoke <keyid>")
	}
	keyid := fs.Arg(0)

	repo, closeFn, err := openRepo(ctx, *dbURL)
	if err != nil {
		return err
	}
	defer closeFn()

	if err := repo.Revoke(ctx, keyid); err != nil {
		return err
	}
	fmt.Printf("key %s revoked\n", keyid)
	return nil
}

func runKeysRotateCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("keys rotate", flag.ContinueOnError)
	dbURL := fs.String("database-url", "", "postgres connection string (default: $DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("keys rotate: usage: proxy keys rotate <keyid>")
	}
	oldKeyID := fs.Arg(0)

	repo, closeFn, err := openRepo(ctx, *dbURL)
	if err != nil {
		return err
	}
	defer closeFn()

	// Rotate carries the old key's project, providers, note and expiry
	// forward onto the new key, and revokes the old one, atomically.
	full, k, err := repo.Rotate(ctx, oldKeyID)
	if err != nil {
		return err
	}

	fmt.Printf("key rotated: %s -> %s (project=%q)\n", oldKeyID, k.KeyID, k.Project)
	fmt.Printf("\n  %s\n\n", full)
	fmt.Println("This key is shown once. Save it now — it cannot be recovered later.")
	fmt.Printf("old key %s is now revoked.\n", oldKeyID)
	return nil
}
