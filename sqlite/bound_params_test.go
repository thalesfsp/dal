//go:build cgo

package sqlite

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v3/internal/sqltest"
	"github.com/thalesfsp/params/v2/create"
	"github.com/thalesfsp/params/v2/retrieve"
	"github.com/thalesfsp/params/v2/update"
)

var (
	recordingOnce sync.Once
	recording     *sqltest.Recorder
)

// newRecordingStorage opens a temp-file database through a driver that
// records every statement, with the shared test table created.
func newRecordingStorage(t *testing.T, schema string) (*SQLite, *sqltest.Recorder) {
	t.Helper()

	recordingOnce.Do(func() { recording = sqltest.Register("sqlite-recording", nil) })

	original := driverName
	driverName = "sqlite-recording"

	t.Cleanup(func() { driverName = original })

	str, err := New(t.Context(), "file:"+filepath.Join(t.TempDir(), "bound.db"))
	require.NoError(t, err)

	t.Cleanup(func() { _ = str.Close() })

	_, err = str.Client.ExecContext(t.Context(), schema)
	require.NoError(t, err)

	return str, recording
}

const boundTable = "bound"

// Retrieve, Create, Update, and Delete bind every value as a `?` parameter;
// hostile values round-trip unchanged and the table survives.
func TestSQLite_CRUDBindsParameters(t *testing.T) {
	str, rec := newRecordingStorage(t,
		"CREATE TABLE "+boundTable+" (id TEXT PRIMARY KEY, name TEXT NOT NULL, version TEXT NOT NULL)")

	sqltest.CheckBoundCRUD(t, str, boundTable, rec, "?")
}

// The adapter builds with goqu's sqlite3 dialect (backtick quoting), not the
// default dialect goqu silently falls back to for an unregistered name.
func TestSQLite_UsesGoquSQLite3Dialect(t *testing.T) {
	str, rec := newRecordingStorage(t,
		"CREATE TABLE "+boundTable+" (id TEXT PRIMARY KEY, name TEXT NOT NULL, version TEXT NOT NULL)")

	rec.Reset()

	var got sqltest.Row
	require.Error(t, str.Retrieve(t.Context(), "missing", boundTable, &got, &retrieve.Retrieve{}))

	stmts := rec.Statements()
	require.Len(t, stmts, 1)
	assert.Equal(t, "SELECT * FROM `bound` WHERE (`id` = ?)", stmts[0].Query)
	assert.Equal(t, []any{"missing"}, stmts[0].Args)
}

type typedRow struct {
	ID   string    `db:"id"`
	At   time.Time `db:"at"`
	Blob []byte    `db:"blob"`
	Note *string   `db:"note"`
}

// Prepared mode with values that need driver conversion: a time.Time, a
// []byte, and a nil pointer must still produce valid SQL and round-trip.
func TestSQLite_CRUDBindsTypedValues(t *testing.T) {
	str, _ := newRecordingStorage(t,
		"CREATE TABLE typed (id TEXT PRIMARY KEY, at DATETIME NOT NULL, blob BLOB, note TEXT)")

	ctx := t.Context()
	note := "it's a note with ? and $1"
	at := time.Date(2026, 12, 8, 1, 2, 3, 456789000, time.UTC)

	in := &typedRow{ID: "t1", At: at, Blob: []byte{0, 1, '\'', 0xff}, Note: &note}

	_, err := str.Create(ctx, in.ID, "typed", in, &create.Create{})
	require.NoError(t, err)

	var got typedRow
	require.NoError(t, str.Retrieve(ctx, in.ID, "typed", &got, &retrieve.Retrieve{}))
	assert.True(t, at.Equal(got.At), "time round-trips: got %v", got.At)
	assert.Equal(t, in.Blob, got.Blob)
	require.NotNil(t, got.Note)
	assert.Equal(t, note, *got.Note)

	upd := &typedRow{ID: "t1", At: at.Add(time.Hour), Blob: nil, Note: nil}
	require.NoError(t, str.Update(ctx, in.ID, "typed", upd, &update.Update{}))

	got = typedRow{}
	require.NoError(t, str.Retrieve(ctx, in.ID, "typed", &got, &retrieve.Retrieve{}))
	assert.True(t, upd.At.Equal(got.At))
	assert.Nil(t, got.Blob)
	assert.Nil(t, got.Note, "a nil pointer is stored as NULL")
}
