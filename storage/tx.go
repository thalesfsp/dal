package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

//////
// Const, vars, and types.
//////

// ErrTxUnsupported is returned by WithTx when the storage does not implement
// ITransactioner.
var ErrTxUnsupported = errors.New("storage does not support transactions")

// Constraint-violation sentinels. Adapters that support transactions map their
// driver's constraint errors to a *ConstraintError whose Kind is one of these,
// so callers can test with errors.Is without matching error text.
var (
	// ErrUniqueViolation is a UNIQUE or PRIMARY KEY violation (postgres 23505).
	ErrUniqueViolation = errors.New("unique constraint violation")

	// ErrForeignKeyViolation is a FOREIGN KEY violation (postgres 23503).
	ErrForeignKeyViolation = errors.New("foreign key constraint violation")

	// ErrCheckViolation is a CHECK constraint violation (postgres 23514).
	ErrCheckViolation = errors.New("check constraint violation")

	// ErrNotNullViolation is a NOT NULL constraint violation (postgres 23502).
	ErrNotNullViolation = errors.New("not null constraint violation")
)

// Retryable transaction sentinels. Adapters wrap the driver error so both
// errors.Is(err, ErrSerializationFailure) and errors.As(err, &driverErr) hold.
// The usual response is to run the whole transaction again.
var (
	// ErrSerializationFailure is a serialization failure (postgres 40001):
	// a concurrent transaction made this one impossible to serialize.
	ErrSerializationFailure = errors.New("serialization failure")

	// ErrDeadlock is a detected deadlock (postgres 40P01). SQLite has no
	// deadlock error: lock waits there end in SQLITE_BUSY instead.
	ErrDeadlock = errors.New("deadlock detected")
)

// ErrTxControlStatement is returned by a Tx method, without sending anything,
// when the statement's first keyword (after a byte order mark, whitespace, and
// SQL comments) ends or starts a transaction: BEGIN, START, COMMIT, END,
// ABORT, ROLLBACK (but not ROLLBACK TO a savepoint), or PREPARE TRANSACTION.
// WithTx owns the transaction's boundaries; use SAVEPOINT, RELEASE, and
// ROLLBACK TO inside fn. The check is best-effort, not a security boundary:
// only the first statement is read, and callers own their SQL.
var ErrTxControlStatement = errors.New("transaction control statement is not allowed inside WithTx")

// ErrTxAborted means the database ended the transaction before fn returned,
// for example a SQLite `INSERT OR ROLLBACK` conflict or a trigger calling
// `RAISE(ROLLBACK, ...)`. Every later Tx call returns it without sending
// anything, and WithTx returns it (joined with fn's own error, if any): it
// never reports success for such a transaction. It also matches
// sql.ErrTxDone in errors.Is.
var ErrTxAborted error = txAbortedError{}

// txAbortedError is ErrTxAborted's type; it matches sql.ErrTxDone in errors.Is.
type txAbortedError struct{}

// Error implements the error interface.
func (txAbortedError) Error() string { return "transaction was ended by the database inside WithTx" }

// Is reports whether target is sql.ErrTxDone.
func (txAbortedError) Is(target error) bool { return target == sql.ErrTxDone }

// ErrNoRows is returned by Tx.GetContext when the query matches no row.
// Both errors.Is(err, ErrNoRows) and errors.Is(err, sql.ErrNoRows) hold, so
// code written against database/sql keeps working. A raw sql.ErrNoRows is not
// ErrNoRows.
var ErrNoRows error = noRowsError{}

// noRowsError is ErrNoRows' type; it matches sql.ErrNoRows in errors.Is.
type noRowsError struct{}

// Error implements the error interface.
func (noRowsError) Error() string { return sql.ErrNoRows.Error() }

// Is reports whether target is sql.ErrNoRows.
func (noRowsError) Is(target error) bool { return target == sql.ErrNoRows }

// ConstraintError is a typed constraint violation reported by the database.
//
// errors.Is(err, Kind) is true, and Unwrap returns the driver's own error, so
// errors.As still reaches it (e.g. *pq.Error or sqlite3.Error).
type ConstraintError struct {
	// Kind is one of ErrUniqueViolation, ErrForeignKeyViolation,
	// ErrCheckViolation, or ErrNotNullViolation.
	Kind error

	// Constraint names the violated constraint when the driver reports it:
	// postgres gives the constraint name (e.g. "users_email_key"); sqlite
	// gives what its message names (e.g. "users.email" for a UNIQUE index,
	// empty for FOREIGN KEY). Use it to tell two unique keys apart.
	Constraint string

	// Err is the original driver error.
	Err error
}

// Error implements the error interface.
func (e *ConstraintError) Error() string {
	if e.Constraint != "" {
		return fmt.Sprintf("%v (constraint %q): %v", e.Kind, e.Constraint, e.Err)
	}

	return fmt.Sprintf("%v: %v", e.Kind, e.Err)
}

// Is reports whether target is this error's Kind.
func (e *ConstraintError) Is(target error) bool {
	return e.Kind != nil && target == e.Kind
}

// Unwrap returns the driver error.
func (e *ConstraintError) Unwrap() error {
	return e.Err
}

// Tx is a transaction-scoped SQL handle. Every method takes bind parameters;
// never interpolate values into the query.
//
// Constraint violations come back as *ConstraintError (see the Err*Violation
// sentinels), serialization failures and deadlocks match
// ErrSerializationFailure and ErrDeadlock where the adapter reports them, and
// any other driver error is returned unchanged.
//
// A Tx runs one statement at a time; its methods are safe to call from
// several goroutines, which then take turns. They are not re-entrant: never
// call a Tx method from code that runs inside another call on the same Tx,
// such as a sql.Scanner's Scan running while GetContext or SelectContext fills
// dest. That call waits for the one it is inside, which never finishes: a
// deadlock. A sql.Scanner must also not panic: database/sql then leaves the
// rows locked, closing them blocks, and WithTx never gets to roll back.
type Tx interface {
	// ExecContext executes a statement that returns no rows.
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)

	// GetContext scans exactly one row into dest. When there is none it
	// returns ErrNoRows, which also matches sql.ErrNoRows.
	GetContext(ctx context.Context, dest any, query string, args ...any) error

	// SelectContext scans every row into dest, which must be a pointer to a
	// slice.
	SelectContext(ctx context.Context, dest any, query string, args ...any) error

	// Rebind converts `?` placeholders into the driver's bind syntax (`$1` for
	// postgres).
	Rebind(query string) string
}

// TxOptions configures a transaction. A nil *TxOptions means the defaults.
type TxOptions struct {
	// Isolation is the isolation level. Zero means the driver default.
	// postgres honours every level it supports; sqlite accepts the default,
	// sql.LevelRepeatableRead, and sql.LevelSerializable (it is always
	// serializable) and rejects the others.
	Isolation sql.IsolationLevel

	// ReadOnly makes the transaction read-only: writes inside it fail.
	ReadOnly bool
}

// ITransactioner is implemented by adapters that support transactions. It is
// deliberately not part of IStorage.
//
// WithTx runs fn in one transaction:
//   - fn returns nil: the transaction commits, and a commit error is returned.
//   - fn returns an error: the transaction rolls back and that error is
//     returned intact (joined with the rollback error if rollback also fails).
//   - fn panics: the transaction rolls back and the panic continues.
//   - the database ended the transaction inside fn (where the adapter can
//     tell, see ErrTxAborted): ErrTxAborted is returned, joined with fn's
//     error, and nothing is committed.
//
// fn must not start or end the transaction itself: Tx refuses transaction
// control statements with ErrTxControlStatement.
//
// Nested transactions are not supported: inside fn, use tx, never the
// adapter's own methods (Create, Update, ...), which run outside the unit and
// may block on the transaction's lock. A nil fn is an error and no transaction
// is started.
type ITransactioner interface {
	WithTx(ctx context.Context, opts *TxOptions, fn func(ctx context.Context, tx Tx) error) error
}

//////
// Generic functions.
//////

// WithTx runs fn in a transaction on s, or returns ErrTxUnsupported if s does
// not implement ITransactioner. See ITransactioner for the semantics.
func WithTx(ctx context.Context, s IStorage, opts *TxOptions, fn func(ctx context.Context, tx Tx) error) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	t, ok := s.(ITransactioner)
	if !ok {
		return ErrTxUnsupported
	}

	return t.WithTx(ctx, opts, fn)
}
