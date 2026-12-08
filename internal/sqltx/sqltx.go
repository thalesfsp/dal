// Package sqltx holds the transaction plumbing shared by the SQL adapters: the
// storage.Tx wrapper and the commit / rollback / panic control flow.
package sqltx

import (
	"context"
	"database/sql"
	"errors"

	"github.com/thalesfsp/dal/v3/storage"
)

// ErrNilFunc is returned when WithTx is called with a nil function.
var ErrNilFunc = errors.New("transaction function is nil")

// Querier is the subset of *sqlx.Tx and *sqlx.Conn the wrapper needs.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	GetContext(ctx context.Context, dest any, query string, args ...any) error
	SelectContext(ctx context.Context, dest any, query string, args ...any) error
	Rebind(query string) string
}

// MapFunc turns a driver error into a *storage.ConstraintError when it is a
// constraint violation, wraps it with storage.ErrDeadlock or
// storage.ErrSerializationFailure when it is one of those, and returns it
// unchanged otherwise.
type MapFunc func(err error) error

// tx implements storage.Tx. The handle is an unexported field, never embedded,
// so the caller's function cannot type-assert Commit or Rollback out of it.
type tx struct {
	q      Querier
	mapErr MapFunc
}

// ExecContext implements storage.Tx.
func (t *tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	res, err := t.q.ExecContext(ctx, query, args...)

	return res, Map(err, t.mapErr)
}

// GetContext implements storage.Tx.
func (t *tx) GetContext(ctx context.Context, dest any, query string, args ...any) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	err := t.q.GetContext(ctx, dest, query, args...)

	// A context cancelled mid-query can close the result set early, which a
	// driver may report as "no rows". That is a cancellation, not an absence.
	if errors.Is(err, sql.ErrNoRows) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}

	return Map(err, t.mapErr)
}

// SelectContext implements storage.Tx.
func (t *tx) SelectContext(ctx context.Context, dest any, query string, args ...any) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	return Map(t.q.SelectContext(ctx, dest, query, args...), t.mapErr)
}

// Rebind implements storage.Tx.
func (t *tx) Rebind(query string) string {
	return t.q.Rebind(query)
}

// NewTx wraps q as a storage.Tx whose errors go through mapErr.
func NewTx(q Querier, mapErr MapFunc) storage.Tx {
	return &tx{q: q, mapErr: mapErr}
}

// Map types err: sql.ErrNoRows becomes storage.ErrNoRows, and anything else
// goes through mapErr (constraint and retryable driver errors). A nil or
// already typed error is returned unchanged, so mapping twice is harmless.
func Map(err error, mapErr MapFunc) error {
	if err == nil || isTyped(err) {
		return err
	}

	if errors.Is(err, sql.ErrNoRows) {
		return storage.ErrNoRows
	}

	return mapErr(err)
}

// isTyped reports whether err already carries one of the storage sentinels.
func isTyped(err error) bool {
	if _, ok := errors.AsType[*storage.ConstraintError](err); ok {
		return true
	}

	return errors.Is(err, storage.ErrNoRows) ||
		errors.Is(err, storage.ErrDeadlock) ||
		errors.Is(err, storage.ErrSerializationFailure)
}

// Run executes fn with t, then calls commit when fn returns nil, or rollback
// when fn returns an error or panics. A panic continues after rollback with
// its original value and stack. Commit errors go through mapErr.
//
// A context that is done by the time fn returns rolls the unit back even if
// fn returned nil: some drivers (go-sqlite3 on a pinned connection) would
// otherwise still run COMMIT. Tx methods likewise refuse a done context.
func Run(
	ctx context.Context,
	t storage.Tx,
	fn func(ctx context.Context, tx storage.Tx) error,
	commit func() error,
	rollback func() error,
	mapErr MapFunc,
) error {
	finished := false

	defer func() {
		// fn panicked (or called runtime.Goexit): undo the unit. The panic
		// keeps propagating because nothing here recovers it.
		if !finished {
			_ = rollback()
		}
	}()

	fnErr := fn(ctx, t)
	finished = true

	if fnErr == nil {
		fnErr = ctx.Err()
	}

	if fnErr != nil {
		if rbErr := rollback(); rbErr != nil {
			return errors.Join(fnErr, rbErr)
		}

		return fnErr
	}

	return Map(commit(), mapErr)
}
