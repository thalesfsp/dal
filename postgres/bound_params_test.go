//go:build cgo

package postgres

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v3/internal/shared"
	"github.com/thalesfsp/dal/v3/internal/sqltest"
)

var (
	recordingOnce sync.Once
	recording     *sqltest.Recorder
)

// newRecordingStorage is newSQLiteStorageWithTable over a driver that records
// every statement. SQLite accepts postgres' `$N` placeholders and quoting.
func newRecordingStorage(t *testing.T) (*Postgres, *sqltest.Recorder) {
	t.Helper()

	recordingOnce.Do(func() { recording = sqltest.Register("postgres-recording", nil) })

	originalDriver := driverName
	driverName = "postgres-recording"

	t.Cleanup(func() { driverName = originalDriver })

	str, err := New(t.Context(), fmt.Sprintf("file:postgresbound%d?mode=memory&cache=shared", sqliteDBSeq.Add(1)))
	require.NoError(t, err)

	t.Cleanup(func() { _ = str.Close() })

	require.NoError(t, str.createTable(t.Context(), shared.TableName, testTableDefinition))

	return str, recording
}

// Retrieve, Create, Update, and Delete bind every value as a `$N` parameter;
// hostile values round-trip unchanged and the table survives.
func TestPostgres_CRUDBindsParameters(t *testing.T) {
	str, rec := newRecordingStorage(t)

	sqltest.CheckBoundCRUD(t, str, shared.TableName, rec, "$1")
}

// Hostile values round-trip unchanged through CRUD against a real postgres
// server (CI only), and the table survives. It passes no recorder, so it does
// not see the SQL text and cannot tell bound values from escaped ones: binding
// itself is proven by the recorder-backed TestPostgres_CRUDBindsParameters.
func TestPostgres_CRUDRoundTripsHostileValues_Integration(t *testing.T) {
	if testing.Short() || !shared.IsEnvironment(shared.Integration) {
		t.Skip("Skipping test. Not in e2e " + shared.Integration + " environment.")
	}

	host := os.Getenv("POSTGRES_HOST")
	if host == "" {
		t.Fatal("POSTGRES_HOST is not set")
	}

	p, err := New(t.Context(), host)
	require.NoError(t, err)

	t.Cleanup(func() { _ = p.Close() })

	table := fmt.Sprintf("dal_bound_it_%d", time.Now().UnixNano())
	require.NoError(t, p.createTable(t.Context(), table, testTableDefinition))

	t.Cleanup(func() { _ = p.deleteTable(context.Background(), table) })

	sqltest.CheckBoundCRUD(t, p, table, nil, "")
}
