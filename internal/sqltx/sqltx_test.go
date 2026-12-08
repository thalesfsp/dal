package sqltx

import (
	"context"
	"database/sql"
	"errors"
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
	err   error
	calls []string
}

func (f *fakeQuerier) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	f.calls = append(f.calls, "exec")

	return nil, f.err
}

func (f *fakeQuerier) GetContext(context.Context, any, string, ...any) error {
	f.calls = append(f.calls, "get")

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
