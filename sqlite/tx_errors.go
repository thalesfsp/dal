//go:build cgo

package sqlite

import (
	"errors"
	"strings"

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
	if !ok {
		return err
	}

	return &storage.ConstraintError{Kind: kind, Constraint: constraintName(se.Error()), Err: err}
}

// constraintName returns what SQLite names after "constraint failed: " in a
// constraint error message: the columns for UNIQUE and NOT NULL (e.g.
// "users.email"), the name or expression for CHECK. It is empty when the
// message names nothing, as for FOREIGN KEY.
func constraintName(msg string) string {
	_, name, _ := strings.Cut(msg, "constraint failed: ")

	return name
}
