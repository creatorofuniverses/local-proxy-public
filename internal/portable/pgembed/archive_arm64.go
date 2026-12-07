//go:build portable && arm64

package pgembed

import _ "embed"

// archive is zonky's embedded-postgres-binaries .txz for linux/arm64, put in
// place by scripts/build-portable.sh.
//
//go:embed archive/postgres-linux-arm64.txz
var archive []byte
