#!/usr/bin/env bash
# Run the DB-backed Go test suite against the portable binary's embedded
# Postgres: no Docker, no external database.
#
#   scripts/test-embedded-pg.sh            go test ./... -race -count=1 -p 1
#   PKGS=./internal/config/ scripts/test-embedded-pg.sh   narrowed package list
#
# Needs python3 (to pick a free port) and uses dist/proxy-portable-linux-amd64,
# building it with scripts/build-portable.sh when missing.
#
# The throwaway home lives under ${TMPDIR:-/tmp} (tmpfs on the dev host) and
# is removed on exit. LP_PG_PORT is a free port picked here; never a fixed one.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
BIN="$ROOT/dist/proxy-portable-linux-amd64"
PKGS=${PKGS:-./...}

if [ ! -x "$BIN" ]; then
	"$ROOT/scripts/build-portable.sh" amd64
fi

WORK=$(mktemp -d "${TMPDIR:-/tmp}/lp-test.XXXXXX")
HOME_DIR="$WORK/lp-test-home"
OUT="$WORK/db.out"
DB_PID=
cleanup() {
	if [ -n "$DB_PID" ] && kill -0 "$DB_PID" 2>/dev/null; then
		kill -TERM "$DB_PID" 2>/dev/null || true
		wait "$DB_PID" 2>/dev/null || true
	fi
	rm -rf "$WORK"
}
trap cleanup EXIT

free_port() {
	python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

: >"$OUT" # exists before the first grep; the background redirect races
LP_PG_PORT=$(free_port) "$BIN" portable --home "$HOME_DIR" db >"$OUT" 2>&1 &
DB_PID=$!

DSN=
for _ in $(seq 1 120); do
	DSN=$(grep -m1 '^postgres://' "$OUT" || true)
	[ -n "$DSN" ] && break
	if ! kill -0 "$DB_PID" 2>/dev/null; then
		echo "embedded postgres exited early:" >&2
		cat "$OUT" >&2
		exit 1
	fi
	sleep 0.5
done
if [ -z "$DSN" ]; then
	echo "timed out waiting for the embedded postgres DSN:" >&2
	cat "$OUT" >&2
	exit 1
fi

cd "$ROOT"
# shellcheck disable=SC2086 # PKGS is a space-separated package list
TEST_DATABASE_URL="$DSN" go test $PKGS -race -count=1 -p 1
