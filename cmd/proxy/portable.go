//go:build portable

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"

	"local-proxy/internal/config"
	"local-proxy/internal/portable"
)

const portableUsage = `usage: proxy portable [--home DIR] <serve|start|stop|status|logs|db|keys|export|enrich|report|dump|restore> [args]

Runs the proxy, its enrichment worker and an embedded Postgres 17 from one
home directory (default ./lp-home) without root or Docker. The home holds
config.yaml (no database_url), a 0600 .env with the provider keys, the
database and the logs.

  serve    run in the foreground: Postgres, the proxy and the enrich child
  start    run serve in the background; prints the listen address once ready
  stop     stop the background instance (SIGTERM, ordered shutdown)
  status   [--json] running or not, pid, uptime, ports, data size, recent calls
  logs     [-f] [--postgres] [-n 100] print or follow log/proxy.log, or the
           newest Postgres log
  db       run only the home's Postgres in the foreground and print its DSN
  keys     manage virtual keys, as 'proxy keys', on the home's database
  export   export recorded calls, as 'proxy export', from the home's database
  enrich   run route enrichment, as 'proxy enrich' (--config is the home's)
  report   [--since 7d] [--until now] [--out FILE]: write a static HTML report
           of recorded calls (stdout by default), as 'proxy report'
  dump     --out FILE [--host NAME]: write the home's database to one tar.gz
           archive (a single snapshot; works while the instance runs)
  restore  --in FILE: load a dump into this home's empty database, all or
           nothing; the instance must be stopped

keys, export, enrich, report and dump use the running instance's Postgres, or start
it for the duration of the command when nothing runs on the home.
`

// unsafeHomeChars are refused in the home path: pg_ctl passes log_directory
// (a path under the home) through /bin/sh inside double quotes.
var unsafeHomeChars = []struct{ char, name string }{
	{`"`, "double quote"}, {"$", "dollar sign"}, {"`", "backtick"},
	{`\`, "backslash"}, {"\n", "newline"},
}

// checkHomePath refuses a home path pg_ctl's shell would mangle, naming the
// offending characters.
func checkHomePath(abs string) error {
	var found []string
	for _, c := range unsafeHomeChars {
		if strings.Contains(abs, c.char) {
			found = append(found, c.name)
		}
	}
	if len(found) == 0 {
		return nil
	}
	return fmt.Errorf("portable: home path %q contains a %s, which Postgres's pg_ctl cannot pass through its shell; choose another directory",
		abs, strings.Join(found, " and "))
}

func runPortableCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("portable", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(fs.Output(), portableUsage) }
	homeDir := fs.String("home", "./lp-home", "portable home directory")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	rest := fs.Args()
	if len(rest) == 0 {
		fmt.Fprint(os.Stderr, portableUsage)
		return errors.New("portable: no command given")
	}
	cmd, cmdArgs := rest[0], rest[1:]
	switch cmd {
	case "help", "-h", "--help":
		fmt.Print(portableUsage)
		return nil
	case "serve", "start", "stop", "status", "logs", "db", "keys", "export", "enrich", "report", "dump", "restore":
	default:
		fmt.Fprint(os.Stderr, portableUsage)
		return fmt.Errorf("portable: unknown command %q", cmd)
	}

	abs, err := filepath.Abs(*homeDir)
	if err != nil {
		return fmt.Errorf("portable: resolve home %q: %w", *homeDir, err)
	}
	if err := checkHomePath(abs); err != nil {
		return err
	}
	home, err := portable.OpenHome(abs)
	if err != nil {
		return fmt.Errorf("portable: %w", err)
	}

	if cmd == "serve" {
		if len(cmdArgs) != 0 {
			return fmt.Errorf("serve: unexpected arguments: %v", cmdArgs)
		}
		// portableServe orders its own shutdown on SIGINT/SIGTERM.
		return portableServe(ctx, home)
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch cmd {
	case "start":
		return portableStartCmd(ctx, home, cmdArgs)
	case "stop":
		return portableStopCmd(home, cmdArgs)
	case "status":
		return portableStatusCmd(ctx, home, cmdArgs)
	case "logs":
		return portableLogs(ctx, home, cmdArgs, os.Stdout)
	case "db":
		return portableDB(ctx, home, cmdArgs)
	case "keys":
		return portableKeys(ctx, home, cmdArgs)
	case "export":
		return portableExport(ctx, home, cmdArgs)
	case "report":
		return portableReport(ctx, home, cmdArgs)
	case "dump":
		return portableDump(ctx, home, cmdArgs)
	case "restore":
		return portableRestore(ctx, home, cmdArgs)
	default: // enrich
		return portableEnrich(ctx, home, cmdArgs)
	}
}

// portablePrepare reads the home's .env into the environment (refusing
// DATABASE_URL) and loads its config.yaml. The caller sets DatabaseURL.
func portablePrepare(home portable.Home) (*config.Config, error) {
	vars, err := portable.LoadEnvFile(home.EnvPath())
	if err != nil {
		return nil, fmt.Errorf("portable: %w", err)
	}
	if err := portable.RefuseDatabaseURL(vars); err != nil {
		return nil, fmt.Errorf("portable: %w", err)
	}
	if err := portable.ApplyEnv(vars); err != nil {
		return nil, fmt.Errorf("portable: apply %s: %w", home.EnvPath(), err)
	}
	cfg, err := config.LoadPortable(home.ConfigPath(), home.FallbackPath())
	if err != nil {
		return nil, fmt.Errorf("portable: %s: %w", home.ConfigPath(), err)
	}
	return cfg, nil
}

// refuseExternalDatabase is portablePrepare's database checks alone, for
// commands that need no provider credentials: DATABASE_URL in .env or the
// environment, and database_url in config.yaml (a missing config.yaml is
// not an error here).
func refuseExternalDatabase(home portable.Home) error {
	vars, err := portable.LoadEnvFile(home.EnvPath())
	if err != nil {
		return fmt.Errorf("portable: %w", err)
	}
	if err := portable.RefuseDatabaseURL(vars); err != nil {
		return fmt.Errorf("portable: %w", err)
	}
	set, err := config.PortableDatabaseURLSet(home.ConfigPath())
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return fmt.Errorf("portable: %s: %w", home.ConfigPath(), err)
	case set:
		return fmt.Errorf("portable: %s: config: database_url must not be set in portable mode", home.ConfigPath())
	}
	return nil
}

// pgWantPort is the Postgres port to ask pgembed.Start for: 0 (55432, or a
// free port if that is taken) unless the hidden LP_PG_PORT overrides it.
func pgWantPort() (int, error) {
	v := os.Getenv("LP_PG_PORT")
	if v == "" {
		return 0, nil
	}
	port, err := strconv.Atoi(v)
	if err != nil || port <= 0 || port > 65535 {
		return 0, fmt.Errorf("portable: LP_PG_PORT=%q is not a port", v)
	}
	return port, nil
}

// pgStartLog opens the log for initdb/pg_ctl output before the server's
// logging collector takes over.
func pgStartLog(home portable.Home) (*os.File, error) {
	return openAppend(filepath.Join(home.Dir, "log", "postgres-start.log"))
}

func openAppend(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("portable: open %s: %w", path, err)
	}
	return f, nil
}

// buildVersion identifies the binary in instance.json.
func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	// A module build stamps a version (a pseudo-version carries the
	// revision); otherwise fall back to the VCS revision.
	if v := info.Main.Version; v != "" && v != "(devel)" {
		return v
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" {
			return s.Value
		}
	}
	return "(devel)"
}
