package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/thalesfsp/customerror/v2"
	"github.com/thalesfsp/dal/sqlcommon/v4/sqltx"
	"github.com/thalesfsp/dal/v4/storage"
)

// Enforces ITransactioner interface implementation.
var _ storage.ITransactioner = (*Postgres)(nil)

// constraintKinds maps postgres SQLSTATE codes to the storage sentinels.
var constraintKinds = map[pqerror.Code]error{
	pqerror.UniqueViolation:     storage.ErrUniqueViolation,
	pqerror.ForeignKeyViolation: storage.ErrForeignKeyViolation,
	pqerror.CheckViolation:      storage.ErrCheckViolation,
	pqerror.NotNullViolation:    storage.ErrNotNullViolation,
}

// retryableKinds maps postgres SQLSTATE codes to the retryable sentinels.
var retryableKinds = map[pqerror.Code]error{
	pqerror.TRSerializationFailure: storage.ErrSerializationFailure,
	pqerror.TRDeadlockDetected:     storage.ErrDeadlock,
}

// mapError turns a postgres constraint error into a *storage.ConstraintError,
// wraps a serialization failure (40001) or deadlock (40P01) with its storage
// sentinel, and returns any other error unchanged. The *pq.Error stays
// reachable with errors.As in every case.
func mapError(err error) error {
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) {
		return err
	}

	if kind, ok := constraintKinds[pqErr.Code]; ok {
		return &storage.ConstraintError{Kind: kind, Constraint: pqErr.Constraint, Err: err}
	}

	if kind, ok := retryableKinds[pqErr.Code]; ok {
		return fmt.Errorf("%w: %w", kind, err)
	}

	return err
}

// WithTx runs fn in one transaction. See storage.ITransactioner for the
// commit, rollback, and panic semantics.
//
// opts.Isolation and opts.ReadOnly are passed to the server as given, so
// `sql.LevelSerializable`, read-only `sql.LevelRepeatableRead`, and
// `SELECT ... FOR UPDATE` inside fn work as in postgres. Constraint
// violations, including deferred ones that fail at COMMIT, come back as
// *storage.ConstraintError carrying the constraint name. A serialization
// failure (40001) matches storage.ErrSerializationFailure and a deadlock
// (40P01) storage.ErrDeadlock, in a statement or at COMMIT; retry the whole
// transaction on either. tx.GetContext returns storage.ErrNoRows when no row
// matches. The *pq.Error stays reachable with errors.As.
//
// A tx statement whose first keyword is transaction control (BEGIN, START,
// COMMIT, END, ABORT, ROLLBACK but not ROLLBACK TO, PREPARE TRANSACTION) is
// refused with storage.ErrTxControlStatement before it is sent. The keyword is
// found as postgres would find it: after a byte order mark, whitespace, `--`
// comments (ended by a newline or carriage return), and nested `/* */`
// comments. This check is best-effort, not a security boundary: callers own
// their SQL (values are always bound). Only the first statement is inspected:
// a multi-statement string without args goes over
// pq's simple protocol as is, so it must never contain transaction control;
// nothing here can detect a COMMIT hidden after the first statement.
func (p *Postgres) WithTx(
	ctx context.Context,
	opts *storage.TxOptions,
	fn func(ctx context.Context, tx storage.Tx) error,
) error {
	if fn == nil {
		return sqltx.ErrNilFunc
	}

	sqlOpts := &sql.TxOptions{}
	if opts != nil {
		sqlOpts.Isolation = opts.Isolation
		sqlOpts.ReadOnly = opts.ReadOnly
	}

	tx, err := p.Client.BeginTxx(ctx, sqlOpts)
	if err != nil {
		return customerror.NewFailedToError("begin transaction", customerror.WithError(err))
	}

	rollback := func() error {
		// ErrTxDone means database/sql already rolled back (the context was
		// cancelled), which is the outcome asked for.
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			return err
		}

		return nil
	}

	return sqltx.Run(ctx, sqltx.NewTx(tx, mapError, sqltx.WithNestedComments()), fn, tx.Commit, rollback, mapError)
}
