// Command proxy is the local LLM proxy's binary: it serves the
// pass-through HTTP proxy and provides the operator CLI (key management,
// event export, health checks) around it.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "proxy: %v\n", err)
		os.Exit(1)
	}
}

// run dispatches to a subcommand. Adding one (serve, export,
// healthcheck, ...) is a one-line case here.
func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		usage(os.Stderr)
		return errors.New("no command given")
	}
	switch args[0] {
	case "serve":
		return runServeCmd(ctx, args[1:])
	case "keys":
		return runKeys(ctx, args[1:])
	case "export":
		return runExportCmd(ctx, args[1:])
	case "report":
		return runReportCmd(ctx, args[1:])
	case "dump":
		return runDumpCmd(ctx, args[1:])
	case "restore":
		return runRestoreCmd(ctx, args[1:])
	case "enrich":
		return runEnrichCmd(ctx, args[1:])
	case "healthcheck":
		return runHealthcheckCmd(ctx, args[1:])
	case "portable":
		return runPortableCmd(ctx, args[1:])
	case "help", "-h", "--help":
		usage(os.Stdout)
		return nil
	default:
		usage(os.Stderr)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func usage(w *os.File) {
	writeUsage(w)
}

func writeUsage(w io.Writer) {
	fmt.Fprint(w, `usage: proxy <command> [arguments]

commands:
  serve        run the proxy server (see deploy/config.example.yaml)
  keys         issue, list, revoke, or rotate virtual API keys
  export       dump or summarize recorded calls, filtered by key/project/model/...
  report       write a static single-file HTML report of recorded calls
  dump         write the whole database to one tar.gz archive (a single snapshot)
  restore      load a dump archive into an empty database, all or nothing
  enrich       asynchronously resolve typed provider route metadata
  healthcheck  probe a running proxy's /healthz (used by the container healthcheck)
  portable     run with an embedded Postgres from one home directory (portable build)

Run 'proxy <command> -h' for help with a specific command.
`)
}
