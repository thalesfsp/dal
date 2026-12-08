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
	"github.com/thalesfsp/customerror"
	"github.com/thalesfsp/dal/v3/internal/sqltx"
	"github.com/thalesfsp/dal/v3/storage"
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

	if opts == nil {
		opts = &storage.TxOptions{}
	}

	begin, err := beginStatement(p.Config.DataSourceName, opts)
	if err != nil {
		return err
	}

	conn, err := p.Client.Connx(ctx)
	if err != nil {
		return customerror.NewFailedToError("begin transaction", customerror.WithError(err))
	}

	dirty := false

	defer func() { releaseConn(conn, dirty) }()

	// Cleanup must run even when the caller's context is already cancelled.
	cleanupCtx := context.WithoutCancel(ctx)

	resetQueryOnly := func() {
		if !opts.ReadOnly {
			return
		}

		if _, err := conn.ExecContext(cleanupCtx, "PRAGMA query_only = OFF"); err != nil {
			dirty = true
		}
	}

	if opts.ReadOnly {
		if _, err := conn.ExecContext(ctx, "PRAGMA query_only = ON"); err != nil {
			dirty = true

			return customerror.NewFailedToError("begin transaction", customerror.WithError(err))
		}
	}

	if _, err := conn.ExecContext(ctx, begin); err != nil {
		resetQueryOnly()

		return customerror.NewFailedToError("begin transaction", customerror.WithError(mapError(err)))
	}

	rollback := func() error {
		_, err := conn.ExecContext(cleanupCtx, "ROLLBACK")
		if err != nil {
			dirty = true
		}

		resetQueryOnly()

		return err
	}

	commit := func() error {
		if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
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

	return sqltx.Run(ctx, sqltx.NewTx(conn, mapError), fn, commit, rollback, mapError)
}
