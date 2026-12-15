//go:build cgo

package sqltest

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/customerror/v2"
	"github.com/thalesfsp/dal/v4/storage"
	"github.com/thalesfsp/params/v2/count"
	"github.com/thalesfsp/params/v2/create"
	deleteparams "github.com/thalesfsp/params/v2/delete"
	"github.com/thalesfsp/params/v2/retrieve"
	"github.com/thalesfsp/params/v2/update"
)

// Row matches the adapters' shared test table (id, name, version).
type Row struct {
	ID      string `db:"id"`
	Name    string `db:"name"`
	Version string `db:"version"`
}

// Hostile values: quotes, statement terminators, comments, and placeholder
// literals. Bound as data they round-trip unchanged; interpolated they would
// either break the statement or show up in the SQL text.
const (
	EvilID      = `O'Brien'; DROP TABLE t; --`
	EvilName    = `$1 ? '; DROP TABLE t; -- O'Brien`
	EvilVersion = `?, $2 '); DELETE FROM t; --`
)

// CheckBoundCRUD runs Create → Retrieve → Update → Retrieve → Delete →
// Retrieve on s with hostile values and asserts that every statement the
// adapter sent carried placeholder in its SQL text, never a value, and that
// the values arrived as bound arguments and round-tripped unchanged. The
// table must exist and be empty. A nil rec skips the SQL-text checks, for a
// real server where nothing records statements.
func CheckBoundCRUD(t *testing.T, s storage.IStorage, table string, rec *Recorder, placeholder string) {
	t.Helper()

	ctx := t.Context()

	in := &Row{ID: EvilID, Name: EvilName, Version: "1"}

	reset := func() {
		if rec != nil {
			rec.Reset()
		}
	}

	reset()

	id, err := s.Create(ctx, EvilID, table, in, &create.Create{})
	require.NoError(t, err)
	assert.Equal(t, EvilID, id)
	requireBound(t, rec, "INSERT", placeholder, EvilID, EvilName)

	var got Row

	reset()
	require.NoError(t, s.Retrieve(ctx, EvilID, table, &got, &retrieve.Retrieve{}))
	assert.Equal(t, *in, got)
	requireBound(t, rec, "SELECT", placeholder, EvilID)

	upd := &Row{ID: EvilID, Name: EvilName + " v2", Version: EvilVersion}

	reset()
	require.NoError(t, s.Update(ctx, EvilID, table, upd, &update.Update{}))
	requireBound(t, rec, "UPDATE", placeholder, EvilID, EvilVersion)

	got = Row{}
	require.NoError(t, s.Retrieve(ctx, EvilID, table, &got, &retrieve.Retrieve{}))
	assert.Equal(t, *upd, got)

	reset()
	require.NoError(t, s.Delete(ctx, EvilID, table, &deleteparams.Delete{}))
	requireBound(t, rec, "DELETE", placeholder, EvilID)

	err = s.Retrieve(ctx, EvilID, table, &got, &retrieve.Retrieve{})

	var cErr *customerror.CustomError
	require.ErrorAs(t, err, &cErr)
	assert.Equal(t, http.StatusNotFound, cErr.StatusCode)

	// The table survived every hostile value.
	n, err := s.Count(ctx, table, &count.Count{})
	require.NoError(t, err)
	assert.Equal(t, int64(0), n)
}

// requireBound finds the one recorded statement starting with verb and
// asserts its SQL text carries placeholder and none of values, and that each
// value is among its arguments.
func requireBound(t *testing.T, rec *Recorder, verb, placeholder string, values ...string) {
	t.Helper()

	if rec == nil {
		return
	}

	var found []Statement

	for _, st := range rec.Statements() {
		if strings.HasPrefix(strings.TrimSpace(st.Query), verb) {
			found = append(found, st)
		}
	}

	require.Len(t, found, 1, "exactly one %s statement", verb)

	st := found[0]
	assert.Contains(t, st.Query, placeholder, "%s must use bind parameters", verb)

	for _, v := range []string{"O'Brien", "O''Brien", "DROP TABLE", "DELETE FROM t"} {
		assert.NotContains(t, st.Query, v, "%s must not carry a value in its SQL text", verb)
	}

	for _, v := range values {
		assert.Contains(t, st.Args, v, "%s must send the value as an argument", verb)
	}
}
