//go:build !cgo

package sqlite

import "github.com/jmoiron/sqlx"

// mapError returns err unchanged. Without cgo, go-sqlite3 is a stub that
// cannot open a database and does not define its Error type, so there is no
// constraint error to map.
func mapError(err error) error {
	return err
}

// inTransaction reports true: without cgo no connection can be opened, so
// there is no autocommit state to read, and true is the safe answer (roll back
// or discard).
func inTransaction(*sqlx.Conn) bool {
	return true
}

// boundaryOf returns nil: without cgo there is no SQLite connection to put
// commit and rollback hooks on.
func boundaryOf(*sqlx.Conn) *boundary {
	return nil
}
