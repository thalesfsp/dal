//go:build cgo

package sqlite

import (
	"errors"
	"strings"

	"github.com/jmoiron/sqlx"
	"github.com/mattn/go-sqlite3"
	"github.com/thalesfsp/dal/v3/storage"
)

// constraintKinds maps SQLite extended result codes to the storage sentinels.
var constraintKinds = map[sqlite3.ErrNoExtended]error{
	sqlite3.ErrConstraintUnique:     storage.ErrUniqueViolation,
	sqlite3.ErrConstraintPrimaryKey: storage.ErrUniqueViolation,
	sqlite3.ErrConstraintRowID:      storage.ErrUniqueViolation,
	sqlite3.ErrConstraintForeignKey: storage.ErrForeignKeyViolation,
	sqlite3.ErrConstraintCheck:      storage.ErrCheckViolation,
	sqlite3.ErrConstraintNotNull:    storage.ErrNotNullViolation,
}

// fkTriggerMessage is the message SQLite reports when a foreign key action
// trigger (ON DELETE RESTRICT, ...) refuses a change.
const fkTriggerMessage = "FOREIGN KEY constraint failed"

// mapError turns a SQLite constraint error into a *storage.ConstraintError
// and returns any other error unchanged. SQLite has no deadlock or
// serialization-failure error (lock waits end in SQLITE_BUSY), so nothing maps
// to storage.ErrDeadlock or storage.ErrSerializationFailure here.
func mapError(err error) error {
	var se sqlite3.Error
	if !errors.As(err, &se) {
		return err
	}

	kind, ok := constraintKinds[se.ExtendedCode]

	// SQLite implements foreign key actions such as ON DELETE RESTRICT as
	// triggers, so their violation reports SQLITE_CONSTRAINT_TRIGGER with
	// exactly SQLite's foreign key message. A user trigger's RAISE message
	// that merely contains that text is not a foreign key violation.
	if !ok && se.ExtendedCode == sqlite3.ErrConstraintTrigger &&
		se.Error() == fkTriggerMessage {
		kind, ok = storage.ErrForeignKeyViolation, true
	}

	if !ok {
		return err
	}

	return &storage.ConstraintError{Kind: kind, Constraint: constraintName(se.Error()), Err: err}
}

// inTransaction reports whether conn is inside a transaction, that is, not in
// SQLite's autocommit mode. When it cannot tell (the connection is closed), it
// reports true, so callers roll back or discard rather than trust it.
func inTransaction(conn *sqlx.Conn) bool {
	in := true

	_ = conn.Raw(func(dc any) error {
		if c, ok := dc.(*sqlite3.SQLiteConn); ok {
			in = !c.AutoCommit()
		}

		return nil
	})

	return in
}

// constraintName returns what SQLite names after "constraint failed: " in a
// constraint error message: the columns for UNIQUE and NOT NULL (e.g.
// "users.email"), the name or expression for CHECK. It is empty when the
// message names nothing, as for FOREIGN KEY.
func constraintName(msg string) string {
	_, name, _ := strings.Cut(msg, "constraint failed: ")

	return name
}
