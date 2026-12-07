package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"time"
)

const healthcheckUsage = `usage: proxy healthcheck --addr <url>

Fetches --addr and exits non-zero unless it answers HTTP 200. This is the
container's healthcheck (deploy/compose.yaml): the distroless image has no
shell, curl, or wget, so this subcommand is the only way the container can
report health.
`

func runHealthcheckCmd(ctx context.Context, args []string) error {
	if len(args) > 0 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help") {
		fmt.Print(healthcheckUsage)
		return nil
	}
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	addr := fs.String("addr", "", "URL to probe, e.g. http://127.0.0.1:8080/healthz")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *addr == "" {
		return fmt.Errorf("healthcheck: --addr is required")
	}
	return runHealthcheck(ctx, *addr)
}

// runHealthcheck fetches addr and reports a non-nil error unless it
// answers HTTP 200. Non-zero exit on failure is the whole contract a
// Docker HEALTHCHECK needs.
func runHealthcheck(ctx context.Context, addr string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck: status %d", resp.StatusCode)
	}
	return nil
}
