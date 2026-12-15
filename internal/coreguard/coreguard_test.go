package coreguard

import (
	"os/exec"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v4/tracing"
)

const module = "github.com/thalesfsp/dal/v4/"

// corePackages must never link Elastic code or heavy backend drivers.
var corePackages = []string{
	"storage", "tracing", "memory", "file",
}

var forbiddenCoreDeps = []string{
	"elastic",
	"github.com/aws/",
	"go.mongodb.org/",
	"github.com/redis/",
	"github.com/go-sql-driver/",
	"github.com/lib/pq",
	"github.com/mattn/go-sqlite3",
	"github.com/pkg/sftp",
	"go.etcd.io/bbolt",
	"github.com/doug-martin/goqu",
	"github.com/jmoiron/sqlx",
}

// deps returns `go list -deps` of the given dal packages.
func listGoDeps(t *testing.T, format string, pkgs ...string) []string {
	t.Helper()

	args := make([]string, 0, 4+len(pkgs))
	args = append(args, "list")
	if format != "" {
		args = append(args, "-f", format)
	} else {
		args = append(args, "-deps")
	}
	for _, p := range pkgs {
		args = append(args, module+p)
	}

	out, err := exec.CommandContext(t.Context(), "go", args...).CombinedOutput()
	require.NoError(t, err, "go list failed: %s", out)

	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if format == "" {
		require.Contains(t, lines, module+pkgs[0], "go list output must include the package itself")
	}

	return lines
}

func deps(t *testing.T, pkgs ...string) []string {
	t.Helper()
	return listGoDeps(t, "", pkgs...)
}

func directImports(t *testing.T, pkgs ...string) []string {
	t.Helper()
	return listGoDeps(t, `{{join .Imports "\n"}}`, pkgs...)
}

func matching(lines []string, isBad func(string) bool) []string {
	var bad []string

	for _, l := range lines {
		if isBad(l) {
			bad = append(bad, l)
		}
	}

	return bad
}

// The core packages link no Elastic code or backend driver dependencies at all.
func TestCorePackagesLinkNoElasticOrDriverCode(t *testing.T) {
	for _, pkg := range corePackages {
		t.Run(pkg, func(t *testing.T) {
			bad := matching(deps(t, pkg), func(l string) bool {
				for _, prefix := range forbiddenCoreDeps {
					if strings.Contains(l, prefix) {
						return true
					}
				}

				return false
			})

			assert.Empty(t, bad, "%s must not depend on Elastic or heavy backend drivers", pkg)

			// Verify core packages themselves have migrated off customerror v1.
			// (params/v2 v2.0.1 transitively brings customerror v1 until upgraded upstream.)
			badDirect := matching(directImports(t, pkg), func(l string) bool {
				return l == "github.com/thalesfsp/"+"customerror"
			})
			assert.Empty(t, badDirect, "%s must not directly import customerror v1", pkg)
		})
	}
}

// With every core package linked, nothing was started at init: no goroutine
// runs Elastic code, and dal's tracer is the no-op one.
func TestNothingStartsAtInit(t *testing.T) {
	buf := make([]byte, 1<<20)
	stacks := string(buf[:runtime.Stack(buf, true)])

	assert.NotContains(t, stacks, "go.elastic.co", "a goroutine started by Elastic APM is running")
	assert.Equal(t, tracing.Noop(), tracing.Get(), "the default tracer must be the no-op one")
}
