//go:build portable && amd64

package pgembed

import _ "embed"

// archive is zonky's embedded-postgres-binaries .txz for linux/amd64, put in
// place by scripts/build-portable.sh.
//
//go:embed archive/postgres-linux-amd64.txz
var archive []byte
