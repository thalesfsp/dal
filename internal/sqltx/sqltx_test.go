package sqltx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v3/storage"
)

var (
	errDriver = errors.New("driver error")
	errFn     = errors.New("fn error")
)

// fakeQuerier records calls and returns err from every method.
type fakeQuerier struct {
	err    error
	calls  []string
	during func() // runs inside GetContext, before it returns
}

func (f *fakeQuerier) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	f.calls = append(f.calls, "exec")

	return nil, f.err
}

func (f *fakeQuerier) GetContext(context.Context, any, string, ...any) error {
	f.calls = append(f.calls, "get")

	if f.during != nil {
		f.during()
	}

	return f.err
}

func (f *fakeQuerier) SelectContext(context.Context, any, string, ...any) error {
	f.calls = append(f.calls, "select")

	return f.err
}

func (f *fakeQuerier) Rebind(q string) string { return "rebound:" + q }

// mapToUnique types every error as a unique violation.
func mapToUnique(err error) error {
	return &storage.ConstraintError{Kind: storage.ErrUniqueViolation, Err: err}
}

func TestTx_MapsErrorsOnEveryMethod(t *testing.T) {
	q := &fakeQuerier{err: errDriver}
	tx := NewTx(q, mapToUnique)
	ctx := t.Context()

	_, err := tx.ExecContext(ctx, "x")
	require.ErrorIs(t, err, storage.ErrUniqueViolation)
	require.ErrorIs(t, err, errDriver)
	require.ErrorIs(t, tx.GetContext(ctx, nil, "x"), storage.ErrUniqueViolation)
	require.ErrorIs(t, tx.SelectContext(ctx, nil, "x"), storage.ErrUniqueViolation)
	assert.Equal(t, "rebound:?", tx.Rebind("?"))
	assert.Equal(t, []string{"exec", "get", "select"}, q.calls)

	q.err = nil
	_, err = tx.ExecContext(ctx, "x")
	require.NoError(t, err)
	require.NoError(t, tx.GetContext(ctx, nil, "x"))
	require.NoError(t, tx.SelectContext(ctx, nil, "x"))
}

func TestTx_DoesNotExposeTheHandle(t *testing.T) {
	tx := NewTx(&fakeQuerier{}, mapToUnique)

	_, canCommit := tx.(interface{ Commit() error })
	_, canRollback := tx.(interface{ Rollback() error })
	assert.False(t, canCommit)
	assert.False(t, canRollback)
}

func TestMap_LeavesTypedErrorsAlone(t *testing.T) {
	require.NoError(t, Map(nil, mapToUnique))

	typed := &storage.ConstraintError{Kind: storage.ErrCheckViolation, Err: errDriver}
	wrapped := errors.Join(errFn, typed)
	got := Map(wrapped, mapToUnique)
	assert.Same(t, wrapped, got, "an already typed error must not be wrapped twice")
	assert.NotErrorIs(t, got, storage.ErrUniqueViolation)
}

// recorder counts commit and rollback calls.
type recorder struct {
	commits, rollbacks int
	commitErr, rbErr   error
}

func (r *recorder) commit() error {
	r.commits++

	return r.commitErr
}

func (r *recorder) rollback() error {
	r.rollbacks++

	return r.rbErr
}

func identity(err error) error { return err }

func TestRun_CommitsWhenFnReturnsNil(t *testing.T) {
	r := &recorder{}
	require.NoError(t, Run(t.Context(), nil, func(context.Context, storage.Tx) error { return nil }, r.commit, r.rollback, identity))
	assert.Equal(t, 1, r.commits)
	assert.Equal(t, 0, r.rollbacks)
}

func TestRun_CommitErrorIsMapped(t *testing.T) {
	r := &recorder{commitErr: errDriver}
	err := Run(t.Context(), nil, func(context.Context, storage.Tx) error { return nil }, r.commit, r.rollback, mapToUnique)
	require.ErrorIs(t, err, storage.ErrUniqueViolation)
	require.ErrorIs(t, err, errDriver)
	assert.Equal(t, 0, r.rollbacks)
}

func TestRun_RollsBackAndReturnsFnErrorIntact(t *testing.T) {
	r := &recorder{}
	// A caller's own typed error must come back exactly as returned.
	fnErr := errors.Join(errFn, storage.ErrUniqueViolation)
	err := Run(t.Context(), nil, func(context.Context, storage.Tx) error { return fnErr }, r.commit, r.rollback, mapToUnique)
	assert.Same(t, fnErr, err)
	assert.Equal(t, 0, r.commits)
	assert.Equal(t, 1, r.rollbacks)
}

func TestRun_JoinsRollbackFailure(t *testing.T) {
	r := &recorder{rbErr: errDriver}
	err := Run(t.Context(), nil, func(context.Context, storage.Tx) error { return errFn }, r.commit, r.rollback, identity)
	require.ErrorIs(t, err, errFn)
	require.ErrorIs(t, err, errDriver)
}

func TestRun_RollsBackAndRepanicsWithSameValue(t *testing.T) {
	r := &recorder{}
	type marker struct{ n int }

	want := &marker{n: 42}

	func() {
		defer func() {
			assert.Same(t, want, recover())
		}()

		_ = Run(t.Context(), nil, func(context.Context, storage.Tx) error { panic(want) }, r.commit, r.rollback, identity)
		t.Fatal("Run must re-panic")
	}()

	assert.Equal(t, 0, r.commits)
	assert.Equal(t, 1, r.rollbacks)
}

func TestTx_RefusesDoneContext(t *testing.T) {
	q := &fakeQuerier{}
	tx := NewTx(q, mapToUnique)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := tx.ExecContext(ctx, "x")
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, tx.GetContext(ctx, nil, "x"), context.Canceled)
	require.ErrorIs(t, tx.SelectContext(ctx, nil, "x"), context.Canceled)
	assert.Empty(t, q.calls, "no statement may reach the driver on a done context")
}

func TestRun_DoneContextRollsBackEvenWhenFnReturnsNil(t *testing.T) {
	r := &recorder{}

	ctx, cancel := context.WithCancel(t.Context())

	err := Run(ctx, nil, func(context.Context, storage.Tx) error {
		cancel()

		return nil
	}, r.commit, r.rollback, identity)

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 0, r.commits)
	assert.Equal(t, 1, r.rollbacks)
}

func TestTx_GetContextNoRowsIsTyped(t *testing.T) {
	tx := NewTx(&fakeQuerier{err: sql.ErrNoRows}, identity)

	err := tx.GetContext(t.Context(), nil, "x")
	require.ErrorIs(t, err, storage.ErrNoRows)
	require.ErrorIs(t, err, sql.ErrNoRows)

	_, isConstraint := errors.AsType[*storage.ConstraintError](err)
	assert.False(t, isConstraint)
}

func TestTx_GetContextNoRowsSkipsTheDriverMapper(t *testing.T) {
	// A driver mapper that types everything must not see a no-rows result.
	err := NewTx(&fakeQuerier{err: fmt.Errorf("sqlx: %w", sql.ErrNoRows)}, mapToUnique).GetContext(t.Context(), nil, "x")
	require.ErrorIs(t, err, storage.ErrNoRows)
	assert.NotErrorIs(t, err, storage.ErrUniqueViolation)
}

func TestTx_GetContextOtherFailureIsNotNoRows(t *testing.T) {
	err := NewTx(&fakeQuerier{err: errDriver}, identity).GetContext(t.Context(), nil, "x")
	require.ErrorIs(t, err, errDriver)
	assert.NotErrorIs(t, err, storage.ErrNoRows)
	assert.NotErrorIs(t, err, sql.ErrNoRows)
}

// A context cancelled while the query runs can surface from the driver as
// "no rows" (the result set closed early). That must be reported as the
// context error, never as ErrNoRows.
func TestTx_GetContextCancelledMidQueryIsNotNoRows(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	q := &fakeQuerier{err: sql.ErrNoRows, during: cancel}

	err := NewTx(q, identity).GetContext(ctx, nil, "x")
	require.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, storage.ErrNoRows)
	assert.NotErrorIs(t, err, sql.ErrNoRows)
}

func TestMap_LeavesRetryableAndNoRowsAlone(t *testing.T) {
	for _, typed := range []error{
		fmt.Errorf("%w: %w", storage.ErrDeadlock, errDriver),
		fmt.Errorf("%w: %w", storage.ErrSerializationFailure, errDriver),
	} {
		got := Map(typed, mapToUnique)
		assert.Same(t, typed, got, "already typed: %v", typed)
	}

	assert.Equal(t, storage.ErrNoRows, Map(storage.ErrNoRows, mapToUnique))
}

func TestTxControlKeyword(t *testing.T) {
	rejected := []string{
		"COMMIT",
		"commit",
		"  Commit",
		"/* x */ commit;",
		"-- note\nCOMMIT",
		"/* a */ -- b\n /* c */ END",
		"\t\nEND TRANSACTION",
		";COMMIT",
		"BEGIN",
		"begin immediate",
		"START TRANSACTION",
		"ROLLBACK",
		"rollback;",
		"ROLLBACK TRANSACTION",
		"ROLLBACK WORK",
		"ROLLBACK AND CHAIN",
		"ABORT",
		"PREPARE TRANSACTION 'x'",
		"prepare /* c */ transaction 'x'",
		"COMMIT PREPARED 'x'",
	}

	for _, nested := range []bool{false, true} {
		for _, q := range rejected {
			assert.NotEmpty(t, txControlKeyword(q, nested), "must be rejected (nested=%v): %q", nested, q)
		}
	}

	allowed := []string{
		"",
		"   ",
		"-- only a comment",
		"/* unterminated",
		"SELECT 1",
		"INSERT INTO t (begin, commit) VALUES (1, 2)",
		"UPDATE t SET x = 1 -- COMMIT",
		"/* COMMIT */ SELECT 1",
		"ROLLBACK TO s",
		"ROLLBACK TO SAVEPOINT s",
		"rollback transaction to savepoint s",
		"ROLLBACK WORK TO s",
		"ROLLBACK /* c */ TO s",
		"SAVEPOINT s",
		"RELEASE SAVEPOINT s",
		"PREPARE stmt AS SELECT 1",
		"COMMITTED",
		"BEGINNING",
		"ENDS",
		"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
		"SELECT 1; COMMIT", // only the first statement is inspected
	}

	for _, nested := range []bool{false, true} {
		for _, q := range allowed {
			assert.Empty(t, txControlKeyword(q, nested), "must be allowed (nested=%v): %q", nested, q)
		}
	}
}

// The scanner skips a leading UTF-8 byte order mark, ends a `--` comment at
// a carriage return as well as a newline, and counts block comment depth only
// for a dialect whose comments nest (postgres). SQLite ends a block comment at
// the first `*/`, so there the text after it is a statement.
func TestTxControlKeyword_ScannerEdges(t *testing.T) {
	tests := []struct {
		query        string
		flat, nested bool // rejected under each dialect
	}{
		{"\xef\xbb\xbfCOMMIT", true, true},
		{"\xef\xbb\xbf  /* c */ rollback", true, true},
		{"-- note\rCOMMIT", true, true},
		{"-- note\r\nCOMMIT", true, true},
		{"/* outer /* inner */ COMMIT */ SELECT 1", true, false},
		{"/* a /* b */ COMMIT; */ SELECT 1", true, false},
		{"/* a /* b */ */ COMMIT", false, true}, // flat: stops at the stray "*/", a SQLite syntax error
		{"/* a /* b */ c */ /* d */ END", false, true},
		{"/* a /* b */ COMMIT", true, false}, // unterminated outer comment when nested
		{"/*/ COMMIT */ SELECT 1", false, false},
		{"/**/COMMIT", true, true},
		{"\vCOMMIT", true, true}, // vertical tab is whitespace to postgres
		{"\f\v \tROLLBACK", true, true},
		{"\xef\xbbCOMMIT", false, false}, // not a BOM: stops at the first non-keyword byte
	}

	for _, tc := range tests {
		assert.Equal(t, tc.flat, txControlKeyword(tc.query, false) != "", "flat: %q", tc.query)
		assert.Equal(t, tc.nested, txControlKeyword(tc.query, true) != "", "nested: %q", tc.query)
	}
}

func TestTx_NestedCommentsOption(t *testing.T) {
	ctx := t.Context()
	q := "/* outer /* inner */ COMMIT */ SELECT 1"

	_, err := NewTx(&fakeQuerier{}, identity).ExecContext(ctx, q)
	require.ErrorIs(t, err, storage.ErrTxControlStatement, "flat comments: COMMIT is outside the comment")

	f := &fakeQuerier{}
	_, err = NewTx(f, identity, WithNestedComments()).ExecContext(ctx, q)
	require.NoError(t, err)
	assert.Equal(t, []string{"exec"}, f.calls)
}

func TestTx_WithoutControlCheckSendsEverything(t *testing.T) {
	f := &fakeQuerier{}
	_, err := NewTx(f, identity, WithoutControlCheck()).ExecContext(t.Context(), "COMMIT")
	require.NoError(t, err)
	assert.Equal(t, []string{"exec"}, f.calls)
}

func TestTx_RejectsTxControlWithoutSendingIt(t *testing.T) {
	q := &fakeQuerier{}
	tx := NewTx(q, identity)
	ctx := t.Context()

	_, err := tx.ExecContext(ctx, "/* x */ commit;")
	require.ErrorIs(t, err, storage.ErrTxControlStatement)
	require.ErrorIs(t, tx.GetContext(ctx, nil, "ROLLBACK"), storage.ErrTxControlStatement)
	require.ErrorIs(t, tx.SelectContext(ctx, nil, "END"), storage.ErrTxControlStatement)
	assert.Empty(t, q.calls, "a transaction control statement must never reach the driver")

	_, err = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT s")
	require.NoError(t, err)
	assert.Equal(t, []string{"exec"}, q.calls)
}

func TestTx_AbortedByDatabase(t *testing.T) {
	q := &fakeQuerier{}
	inTx := true
	tx := NewTx(q, identity, WithInTx(func() bool { return inTx }))
	ctx := t.Context()

	_, err := tx.ExecContext(ctx, "x")
	require.NoError(t, err)

	// The database ends the transaction during this statement.
	q.err = errDriver
	q.during = func() { inTx = false }
	err = tx.GetContext(ctx, nil, "x")
	require.ErrorIs(t, err, errDriver)

	q.err, q.during = nil, nil

	_, err = tx.ExecContext(ctx, "x")
	require.ErrorIs(t, err, storage.ErrTxAborted)
	require.ErrorIs(t, tx.GetContext(ctx, nil, "x"), storage.ErrTxAborted)
	require.ErrorIs(t, tx.SelectContext(ctx, nil, "x"), storage.ErrTxAborted)
	assert.Equal(t, []string{"exec", "get"}, q.calls, "nothing reaches the driver once the transaction is over")

	r := &recorder{}
	err = Run(ctx, tx, func(context.Context, storage.Tx) error { return nil }, r.commit, r.rollback, identity)
	require.ErrorIs(t, err, storage.ErrTxAborted)
	assert.Equal(t, 0, r.commits, "an aborted transaction is never committed")
	assert.Equal(t, 1, r.rollbacks)

	err = Run(ctx, tx, func(context.Context, storage.Tx) error { return errFn }, r.commit, r.rollback, identity)
	require.ErrorIs(t, err, errFn)
	require.ErrorIs(t, err, storage.ErrTxAborted)
	assert.Equal(t, 0, r.commits)
}

// A statement that succeeds but leaves the connection outside a transaction
// (e.g. "SELECT 1; COMMIT" run as one string) also ends the unit.
func TestTx_AbortedAfterSuccessfulStatement(t *testing.T) {
	inTx := true
	q := &fakeQuerier{}
	tx := NewTx(q, identity, WithInTx(func() bool { return inTx }))

	inTx = false
	require.NoError(t, tx.SelectContext(t.Context(), nil, "x"))

	_, err := tx.ExecContext(t.Context(), "x")
	require.ErrorIs(t, err, storage.ErrTxAborted)
}
