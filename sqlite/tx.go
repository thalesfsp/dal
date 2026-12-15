package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/jmoiron/sqlx"
	"github.com/thalesfsp/customerror/v2"
	"github.com/thalesfsp/dal/sqlcommon/v4/sqltx"
	"github.com/thalesfsp/dal/v4/storage"
)

// Enforces ITransactioner interface implementation.
var _ storage.ITransactioner = (*SQLite)(nil)

// errUnsupportedIsolation is returned for an isolation level SQLite does not
// accept. SQLite transactions are always serializable.
var errUnsupportedIsolation = errors.New(
	"sqlite supports only the default, repeatable read, or serializable isolation level",
)

// txLockMode returns the lock mode WithTx begins a write transaction with:
// the DSN's `_txlock` value when it sets one, otherwise "immediate". It parses
// the DSN exactly as go-sqlite3 does, and never rewrites it.
func txLockMode(dsn string) string {
	const defaultMode = "immediate"

	pos := strings.IndexRune(dsn, '?')
	if pos < 1 {
		return defaultMode
	}

	params, err := url.ParseQuery(dsn[pos+1:])
	if err != nil {
		return defaultMode
	}

	switch mode := strings.ToLower(params.Get("_txlock")); mode {
	case "immediate", "deferred", "exclusive":
		return mode
	default:
		return defaultMode
	}
}

// beginStatement returns the BEGIN statement for opts on a DSN.
func beginStatement(dsn string, opts *storage.TxOptions) (string, error) {
	// SQLite always runs serializable, which gives every guarantee REPEATABLE
	// READ asks for, so that request is satisfied as is. Weaker levels are
	// rejected: code asking for them usually relies on seeing other
	// transactions' commits, which SQLite will not show.
	if lvl := opts.Isolation; lvl != sql.LevelDefault && lvl != sql.LevelRepeatableRead && lvl != sql.LevelSerializable {
		return "", fmt.Errorf("%w: got %s", errUnsupportedIsolation, lvl)
	}

	if opts.ReadOnly {
		return "BEGIN DEFERRED", nil
	}

	return "BEGIN " + strings.ToUpper(txLockMode(dsn)), nil
}

// releaseConn returns conn to the pool, or discards it when dirty so a
// connection with an open transaction or `query_only` still on is never reused.
func releaseConn(conn *sqlx.Conn, dirty bool) {
	if dirty {
		// Returning ErrBadConn from Raw makes database/sql close the driver
		// connection instead of pooling it.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}

	_ = conn.Close()
}

// WithTx runs fn in one transaction. See storage.ITransactioner for the
// commit, rollback, and panic semantics.
//
// SQLite specifics: the transaction runs on one pinned connection. A write
// transaction starts with `BEGIN IMMEDIATE`, taking the write lock up front so
// concurrent writers queue on the busy timeout instead of failing to upgrade a
// read lock; a DSN that sets `_txlock` (e.g. `_txlock=deferred`) chooses the
// mode instead. ReadOnly starts `BEGIN DEFERRED` with `PRAGMA query_only = ON`,
// reset before the connection goes back to the pool. SQLite is always
// serializable: the default, sql.LevelRepeatableRead (satisfied by
// serializable), and sql.LevelSerializable are accepted, any other level is
// an error. DDL and `PRAGMA user_version` are transactional.
// ConstraintError.Constraint carries what SQLite names in its message (the
// columns, e.g. "users.email", for UNIQUE and NOT NULL; the name or
// expression for CHECK; nothing for FOREIGN KEY). tx.GetContext returns
// storage.ErrNoRows when no row matches. SQLite has no deadlock or
// serialization-failure error; contention surfaces as SQLITE_BUSY.
//
// The transaction boundary is held by SQLite's commit and rollback hooks on
// the pinned connection (cgo builds), without parsing SQL: while fn runs,
// SQLite turns any commit other than WithTx's own final COMMIT into a
// rollback (a COMMIT hidden in a multi-statement string fails with
// SQLITE_CONSTRAINT_COMMITHOOK and its work is undone), and any rollback
// WithTx did not issue (an `INSERT OR ROLLBACK` conflict, a trigger's
// `RAISE(ROLLBACK, ...)`, a ROLLBACK in fn's SQL) ends the Tx, even if fn's
// SQL begins a new transaction right after. Once that happens every later tx
// call returns storage.ErrTxAborted without running, and WithTx returns
// storage.ErrTxAborted (joined with fn's error), never success. The hooks are
// inactive again before the connection goes back to the pool. `RAISE(ABORT,
// ...)` fails only its statement and leaves the transaction open. As extra,
// best-effort layers, a statement whose first keyword is transaction control
// (BEGIN, COMMIT, END, ROLLBACK, ...) is refused with
// storage.ErrTxControlStatement before it is sent (SAVEPOINT, RELEASE, and
// ROLLBACK TO work), and the connection's autocommit state is checked after
// every statement.
// A foreign key enforced by an action trigger (ON DELETE RESTRICT) is
// storage.ErrForeignKeyViolation too.
//
// Inside fn, use tx only. Calling the adapter (Create, Update, ...) from fn
// uses another connection, which waits on this transaction's write lock until
// the busy timeout and then fails; with a one-connection pool it waits for a
// free connection until ctx is done.
func (p *SQLite) WithTx(
	ctx context.Context,
	opts *storage.TxOptions,
	fn func(ctx context.Context, tx storage.Tx) error,
) error {
	if fn == nil {
		return sqltx.ErrNilFunc
	}

	// Snapshot the options: fn may hold the same pointer and change it, which
	// must not change how this transaction is cleaned up.
	var o storage.TxOptions
	if opts != nil {
		o = *opts
	}

	begin, err := beginStatement(p.Config.DataSourceName, &o)
	if err != nil {
		return err
	}

	conn, err := p.Client.Connx(ctx)
	if err != nil {
		return customerror.NewFailedToError("begin transaction", customerror.WithError(err))
	}

	dirty := false

	// The commit and rollback hooks guard this transaction's boundary; they
	// are inactive again before the connection goes back to the pool, on
	// every path (success, error, panic, discard).
	b := boundaryOf(conn)

	defer func() {
		b.disarm()
		releaseConn(conn, dirty)
	}()

	// Cleanup must run even when the caller's context is already cancelled.
	cleanupCtx := context.WithoutCancel(ctx)

	resetQueryOnly := func() {
		if !o.ReadOnly {
			return
		}

		if _, err := conn.ExecContext(cleanupCtx, "PRAGMA query_only = OFF"); err != nil {
			dirty = true
		}
	}

	if o.ReadOnly {
		if _, err := conn.ExecContext(ctx, "PRAGMA query_only = ON"); err != nil {
			dirty = true

			return customerror.NewFailedToError("begin transaction", customerror.WithError(err))
		}
	}

	if _, err := conn.ExecContext(ctx, begin); err != nil {
		// The connection may have come from the pool already inside a
		// transaction (BEGIN then fails): never hand it back like that.
		if inTransaction(conn) {
			dirty = true
		}

		resetQueryOnly()

		return customerror.NewFailedToError("begin transaction", customerror.WithError(mapError(err)))
	}

	b.arm()

	rollback := func() error {
		var err error

		// A statement in fn may already have ended the transaction (see
		// sqltx.WithInTx); then there is nothing to roll back.
		if inTransaction(conn) {
			err = b.own(false, func() error {
				_, err := conn.ExecContext(cleanupCtx, "ROLLBACK")

				return err
			})
			if err != nil {
				dirty = true
			}
		}

		resetQueryOnly()

		return err
	}

	commit := func() error {
		if err := b.own(true, func() error {
			_, err := conn.ExecContext(ctx, "COMMIT")

			return err
		}); err != nil {
			// A failed COMMIT (deferred constraint, busy, cancelled context)
			// leaves the SQLite transaction open: end it.
			if rbErr := rollback(); rbErr != nil {
				return errors.Join(err, rbErr)
			}

			return err
		}

		resetQueryOnly()

		return nil
	}

	// After every statement: the Tx is dead once SQLite left the transaction
	// (autocommit) or rolled back a transaction WithTx did not end (the
	// rollback hook), even if fn's SQL began a new one since.
	stillIn := func() bool { return inTransaction(conn) && !b.endedBehindOurBack() }
	txOpts := []sqltx.Option{}

	if p.txHooksOnly {
		stillIn = func() bool { return !b.endedBehindOurBack() }
		txOpts = append(txOpts, sqltx.WithoutControlCheck())
	}

	t := sqltx.NewTx(conn, mapError, append(txOpts, sqltx.WithInTx(stillIn))...)

	return sqltx.Run(ctx, t, fn, commit, rollback, mapError)
}
