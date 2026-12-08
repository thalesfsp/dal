//go:build !cgo

package sqlite

// mapError returns err unchanged. Without cgo, go-sqlite3 is a stub that
// cannot open a database and does not define its Error type, so there is no
// constraint error to map.
func mapError(err error) error {
	return err
}
