#!/usr/bin/env bash
# Build the portable single-host bundle: proxy + enrichment + embedded
# Postgres 17 in one static binary (go build -tags portable).
#
#   scripts/build-portable.sh [amd64|arm64|all]   build dist/proxy-portable-linux-<arch>
#   scripts/build-portable.sh --print-sha         print the archive hashes for
#                                                 scripts/portable-pg.sha256
#
# The Postgres archive comes from Maven Central (zonky embedded-postgres
# binaries), is verified against scripts/portable-pg.sha256 and copied to
# internal/portable/pgembed/archive/ (git-ignored), where go:embed picks it up.
set -euo pipefail

PG_VERSION=17.5.0
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
SUMS="$ROOT/scripts/portable-pg.sha256"
ARCHIVE_DIR="$ROOT/internal/portable/pgembed/archive"
WORK=$(mktemp -d "${TMPDIR:-/tmp}/portable-pg.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

# zonky names the 64-bit ARM build arm64v8.
maven_arch() {
	case "$1" in
	amd64) echo amd64 ;;
	arm64) echo arm64v8 ;;
	*) echo "unknown arch: $1" >&2; return 1 ;;
	esac
}

# fetch ARCH DIR: download the jar into DIR and extract its single .txz entry
# to DIR/postgres-linux-ARCH.txz.
fetch() {
	local arch=$1 dir=$2 march jar url
	march=$(maven_arch "$arch")
	jar="embedded-postgres-binaries-linux-$march-$PG_VERSION.jar"
	url="https://repo1.maven.org/maven2/io/zonky/test/postgres/embedded-postgres-binaries-linux-$march/$PG_VERSION/$jar"
	echo "downloading $url" >&2
	curl -fsSL --retry 3 -o "$dir/$jar" "$url"
	unzip -p "$dir/$jar" '*.txz' >"$dir/postgres-linux-$arch.txz"
	rm -f "$dir/$jar"
}

# verify ARCH DIR: check DIR/postgres-linux-ARCH.txz against the recorded hash.
verify() {
	local arch=$1 dir=$2 line
	line=$(grep " postgres-linux-$arch.txz\$" "$SUMS") || {
		echo "no hash for postgres-linux-$arch.txz in $SUMS" >&2
		return 1
	}
	(cd "$dir" && echo "$line" | sha256sum -c --quiet -)
}

prepare_archive() {
	local arch=$1
	if [[ -f "$ARCHIVE_DIR/postgres-linux-$arch.txz" ]] && verify "$arch" "$ARCHIVE_DIR" 2>/dev/null; then
		echo "archive for $arch already present and verified" >&2
		return 0
	fi
	fetch "$arch" "$WORK"
	verify "$arch" "$WORK"
	mkdir -p "$ARCHIVE_DIR"
	cp "$WORK/postgres-linux-$arch.txz" "$ARCHIVE_DIR/postgres-linux-$arch.txz"
}

build() {
	local arch=$1
	prepare_archive "$arch"
	mkdir -p "$ROOT/dist"
	(cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH="$arch" \
		go build -tags portable -trimpath -ldflags="-s -w" \
		-o "dist/proxy-portable-linux-$arch" ./cmd/proxy)
	echo "built dist/proxy-portable-linux-$arch" >&2
}

print_sha() {
	local arch
	for arch in amd64 arm64; do
		fetch "$arch" "$WORK"
		(cd "$WORK" && sha256sum "postgres-linux-$arch.txz")
	done
}

case "${1:-amd64}" in
--print-sha) print_sha ;;
amd64 | arm64) build "${1:-amd64}" ;;
all) build amd64; build arm64 ;;
*)
	echo "usage: $0 [amd64|arm64|all] | --print-sha" >&2
	exit 2
	;;
esac
