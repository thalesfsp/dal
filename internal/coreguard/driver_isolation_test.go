package coreguard

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func listPackageDeps(t *testing.T, pkg string) []string {
	t.Helper()

	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", module+pkg).CombinedOutput() //nolint:gosec
	require.NoError(t, err, "go list failed: %s", out)

	return strings.Split(strings.TrimSpace(string(out)), "\n")
}

func TestSQLite_DoesNotLinkPostgresDriver(t *testing.T) {
	sqliteDeps := listPackageDeps(t, "sqlite")

	// Positive control: sqlite links its own driver.
	assert.Contains(t, sqliteDeps, "github.com/mattn/go-sqlite3")

	// Positive control: postgres links github.com/lib/pq.
	postgresDeps := listPackageDeps(t, "postgres")
	assert.Contains(t, postgresDeps, "github.com/lib/pq")

	// Negative control: sqlite must NOT link github.com/lib/pq.
	for _, dep := range sqliteDeps {
		assert.False(t, strings.HasPrefix(dep, "github.com/lib/pq"),
			"sqlite must not import %s", dep)
	}
}
