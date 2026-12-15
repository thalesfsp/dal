package sqlite

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSQLite_DoesNotLinkPostgresDriverOrAPM(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", "github.com/thalesfsp/dal/sqlite/v4").CombinedOutput()
	require.NoError(t, err, "go list failed: %s", out)

	sqliteDeps := strings.Split(strings.TrimSpace(string(out)), "\n")

	// Positive control: sqlite links its own driver.
	assert.Contains(t, sqliteDeps, "github.com/mattn/go-sqlite3")

	// Negative control: sqlite must NOT link github.com/lib/pq or Elastic APM.
	for _, dep := range sqliteDeps {
		assert.False(t, strings.HasPrefix(dep, "github.com/lib/pq"),
			"sqlite must not import %s", dep)
		assert.False(t, strings.HasPrefix(dep, "go.elastic.co/apm"),
			"sqlite must not import %s", dep)
	}

	// Verify sqlite itself does not directly import customerror v1.
	// (params/v2 v2.0.1 transitively brings customerror v1 until upgraded upstream.)
	directOut, err := exec.CommandContext(t.Context(), "go", "list", "-f", `{{join .Imports "\n"}}`, "github.com/thalesfsp/dal/sqlite/v4").CombinedOutput()
	require.NoError(t, err, "go list direct imports failed: %s", directOut)
	for imp := range strings.SplitSeq(strings.TrimSpace(string(directOut)), "\n") {
		assert.NotEqual(t, "github.com/thalesfsp/"+"customerror", imp,
			"sqlite must not directly import customerror v1")
	}
}
