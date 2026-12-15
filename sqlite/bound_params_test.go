//go:build cgo

package sqlite

import (
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/doug-martin/goqu/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/sqlcommon/v4/sqltest"
	"github.com/thalesfsp/dal/v4/storage"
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

// The adapter keeps goqu's default dialect, as in v3.1.1: identifiers are
// double-quoted and values are `?` parameters. goqu's sqlite3 dialect is not
// registered, because it would switch quoting to backticks for every caller.
func TestSQLite_QuotesIdentifiersWithDoubleQuotes(t *testing.T) {
	str, rec := newRecordingStorage(t,
		"CREATE TABLE "+boundTable+" (id TEXT PRIMARY KEY, name TEXT NOT NULL, version TEXT NOT NULL)")

	rec.Reset()

	var got sqltest.Row
	require.Error(t, str.Retrieve(t.Context(), "missing", boundTable, &got, &retrieve.Retrieve{}))

	stmts := rec.Statements()
	require.Len(t, stmts, 1)
	assert.Equal(t, `SELECT * FROM "bound" WHERE ("id" = ?)`, stmts[0].Query)
	assert.Equal(t, []any{"missing"}, stmts[0].Args)
}

// goqu dialects are process-global, so registering goqu's sqlite3 dialect
// from this package would change goqu.Dialect("sqlite3") for any caller in
// the same binary. That dialect rejects window functions; the default one
// does not. An insert-select with ROW_NUMBER() OVER () must keep building
// and run on SQLite.
func TestSQLite_DialectAllowsWindowFunctions(t *testing.T) {
	str, _ := newRecordingStorage(t, "CREATE TABLE src (name TEXT NOT NULL)")

	ctx := t.Context()

	_, err := str.Client.ExecContext(ctx, "CREATE TABLE dst (n INTEGER NOT NULL, name TEXT NOT NULL)")
	require.NoError(t, err)

	_, err = str.Client.ExecContext(ctx, `INSERT INTO src (name) VALUES ('a'), ('b')`)
	require.NoError(t, err)

	// The SELECT carries no dialect of its own, so it is rendered with the
	// INSERT's dialect: the one registered (or not) under Name.
	sel := goqu.From("src").Select(goqu.ROW_NUMBER().Over(goqu.W()), goqu.C("name"))

	query, args, err := goqu.Dialect(Name).Insert("dst").Cols("n", "name").FromQuery(sel).Prepared(true).ToSQL()
	require.NoError(t, err)

	_, err = str.Client.ExecContext(ctx, query, args...)
	require.NoError(t, err)

	var n int
	require.NoError(t, str.Client.GetContext(ctx, &n, `SELECT MAX(n) FROM dst`))
	assert.Equal(t, 2, n)
}

// BulkCreate binds every value as a `?` parameter under the default dialect:
// one multi-row INSERT with double-quoted identifiers, hostile values only in
// its arguments, and both rows round-trip unchanged.
func TestSQLite_BulkCreateBindsParameters(t *testing.T) {
	str, rec := newRecordingStorage(t,
		"CREATE TABLE "+boundTable+" (id TEXT PRIMARY KEY, name TEXT NOT NULL, version TEXT NOT NULL)")

	ctx := t.Context()
	second := sqltest.EvilID + "-2"
	items := []storage.BulkItem{
		{ID: sqltest.EvilID, Value: sqltest.Row{ID: sqltest.EvilID, Name: sqltest.EvilName, Version: sqltest.EvilVersion}},
		{ID: second, Value: sqltest.Row{ID: second, Name: sqltest.EvilName, Version: "1"}},
	}

	rec.Reset()

	result, err := str.BulkCreate(ctx, boundTable, items, nil)
	require.NoError(t, err)
	assert.Equal(t, []int{0, 1}, result.Succeeded)
	assert.Empty(t, result.Failures)

	var inserts []sqltest.Statement

	for _, st := range rec.Statements() {
		if strings.HasPrefix(st.Query, "INSERT") {
			inserts = append(inserts, st)
		}
	}

	require.Len(t, inserts, 1, "one multi-row INSERT")

	ins := inserts[0]
	assert.True(t, strings.HasPrefix(ins.Query, `INSERT INTO "bound" ("id", "name", "version") VALUES (?, ?, ?), (?, ?, ?)`),
		"got %q", ins.Query)
	assert.NotContains(t, ins.Query, "O'Brien")
	assert.NotContains(t, ins.Query, "DROP TABLE")
	assert.Equal(t, []any{
		sqltest.EvilID, sqltest.EvilName, sqltest.EvilVersion,
		second, sqltest.EvilName, "1",
	}, ins.Args)

	var got sqltest.Row
	require.NoError(t, str.Retrieve(ctx, sqltest.EvilID, boundTable, &got, &retrieve.Retrieve{}))
	assert.Equal(t, sqltest.Row{ID: sqltest.EvilID, Name: sqltest.EvilName, Version: sqltest.EvilVersion}, got)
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
