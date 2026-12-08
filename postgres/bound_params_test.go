//go:build cgo

package postgres

import (
	"fmt"
	"sync"
	"testing"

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
