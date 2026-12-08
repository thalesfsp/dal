//go:build cgo

package sqlite

import (
	"errors"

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
// and returns any other error unchanged.
func mapError(err error) error {
	var se sqlite3.Error
	if !errors.As(err, &se) {
		return err
	}

	kind, ok := constraintKinds[se.ExtendedCode]
	if !ok {
		return err
	}

	return &storage.ConstraintError{Kind: kind, Err: err}
}
