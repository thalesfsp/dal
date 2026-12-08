//go:build cgo

package sqlite_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thalesfsp/dal/v3/sqlite"
	"github.com/thalesfsp/dal/v3/storage"
)

// ExampleSQLite_WithTx groups two inserts into one all-or-nothing unit.
func ExampleSQLite_WithTx() {
	ctx := context.Background()

	dir, _ := os.MkdirTemp("", "dal-tx-example")
	defer os.RemoveAll(dir)

	s, err := sqlite.New(ctx, "file:"+filepath.Join(dir, "app.db")+"?_busy_timeout=5000&_journal_mode=WAL&_foreign_keys=on")
	if err != nil {
		panic(err)
	}
	defer s.Close()

	if _, err := s.Client.ExecContext(ctx, "CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT NOT NULL)"); err != nil {
		panic(err)
	}

	insert := func(ids ...string) func(ctx context.Context, tx storage.Tx) error {
		return func(ctx context.Context, tx storage.Tx) error {
			for _, id := range ids {
				if _, err := tx.ExecContext(ctx, tx.Rebind("INSERT INTO users (id, name) VALUES (?, ?)"), id, "user "+id); err != nil {
					return err // any error rolls the whole unit back
				}
			}

			return nil // commit
		}
	}

	// Commits both rows.
	err = storage.WithTx(ctx, s, nil, insert("a", "b"))
	fmt.Println("first:", err)

	// "c" is inserted, then "a" collides: the unit rolls back, "c" included.
	err = storage.WithTx(ctx, s, nil, insert("c", "a"))
	fmt.Println("second is unique violation:", errors.Is(err, storage.ErrUniqueViolation))

	var n int
	_ = s.Client.GetContext(ctx, &n, "SELECT COUNT(*) FROM users")
	fmt.Println("rows:", n)

	// Output:
	// first: <nil>
	// second is unique violation: true
	// rows: 2
}
