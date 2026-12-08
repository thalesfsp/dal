//go:build cgo

package mysql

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
// every statement, rewriting the MySQL-only DELETE form like compatDriver.
func newRecordingStorage(t *testing.T) (*MySQL, *sqltest.Recorder) {
	t.Helper()

	recordingOnce.Do(func() {
		recording = sqltest.Register("mysql-recording", func(q string) string {
			return mysqlDeleteRe.ReplaceAllString(q, "DELETE FROM ")
		})
	})

	originalDriver := driverName
	driverName = "mysql-recording"

	t.Cleanup(func() { driverName = originalDriver })

	str, err := New(t.Context(), fmt.Sprintf("file:mysqlbound%d?mode=memory&cache=shared", sqliteDBSeq.Add(1)))
	require.NoError(t, err)

	t.Cleanup(func() { _ = str.Close() })

	require.NoError(t, str.createTable(t.Context(), shared.TableName, testTableDefinition))

	return str, recording
}

// Retrieve, Create, Update, and Delete bind every value as a `?` parameter;
// hostile values round-trip unchanged and the table survives.
func TestMySQL_CRUDBindsParameters(t *testing.T) {
	str, rec := newRecordingStorage(t)

	sqltest.CheckBoundCRUD(t, str, shared.TableName, rec, "?")
}
