//go:build !portable

package main

import (
	"strings"
	"testing"
)

func TestPortableStubExplainsHowToBuild(t *testing.T) {
	err := run(t.Context(), []string{"portable", "serve"})
	if err == nil || !strings.Contains(err.Error(), "built without portable mode") ||
		!strings.Contains(err.Error(), "scripts/build-portable.sh") {
		t.Fatalf("proxy portable on a default build = %v", err)
	}
	var usageText strings.Builder
	writeUsage(&usageText)
	if !strings.Contains(usageText.String(), "portable") {
		t.Fatalf("usage missing portable: %q", usageText.String())
	}
}
