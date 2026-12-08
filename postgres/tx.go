package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/thalesfsp/customerror"
	"github.com/thalesfsp/dal/v3/internal/sqltx"
	"github.com/thalesfsp/dal/v3/storage"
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

// mapError turns a postgres constraint error into a *storage.ConstraintError
// and returns any other error (e.g. 40001 serialization failure) unchanged.
func mapError(err error) error {
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) {
		return err
	}

	kind, ok := constraintKinds[pqErr.Code]
	if !ok {
		return err
	}

	return &storage.ConstraintError{Kind: kind, Constraint: pqErr.Constraint, Err: err}
}

// WithTx runs fn in one transaction. See storage.ITransactioner for the
// commit, rollback, and panic semantics.
//
// opts.Isolation and opts.ReadOnly are passed to the server as given, so
// `sql.LevelSerializable` and `SELECT ... FOR UPDATE` inside fn work as in
// postgres. Constraint violations, including deferred ones that fail at
// COMMIT, come back as *storage.ConstraintError; a serialization failure
// (40001) is returned unchanged and reachable with errors.As as *pq.Error.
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

	return sqltx.Run(ctx, sqltx.NewTx(tx, mapError), fn, tx.Commit, rollback, mapError)
}
