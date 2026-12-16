// Package testenv prevents required integration tests from silently skipping in CI.
package testenv

import (
	"os"
	"strings"
	"testing"
)

// Require keeps local integration tests optional but fails CI when a dependency is not configured.
func Require(t testing.TB, names ...string) {
	t.Helper()
	var missing []string
	for _, name := range names {
		if strings.TrimSpace(os.Getenv(name)) == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) == 0 {
		return
	}
	message := "missing isolated test configuration: " + strings.Join(missing, ", ")
	if os.Getenv("CI") != "" {
		t.Fatal(message)
	}
	t.Skip(message)
}
