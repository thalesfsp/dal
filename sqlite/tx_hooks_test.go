//go:build cgo

package sqlite

import (
	"context"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v3/storage"
)

// boundaryEscapes are statements that try to end WithTx's transaction from
// inside fn, in ways the keyword guard cannot see (it reads only the first
// keyword) or the autocommit check is fooled by (a new BEGIN restores
// "inside a transaction").
var boundaryEscapes = map[string]struct {
	stmt         string
	fnReturnsErr bool
}{
	"rollback, autocommit insert, begin again": {
		stmt: "SELECT 1; ROLLBACK; INSERT INTO items (id, name, qty) VALUES ('b','b',1); BEGIN",
	},
	"rollback, begin again, insert": {
		stmt: "SELECT 1; ROLLBACK; BEGIN; INSERT INTO items (id, name, qty) VALUES ('b','b',1)",
	},
	"byte order mark before COMMIT": {
		stmt:         "\xef\xbb\xbfCOMMIT",
		fnReturnsErr: true,
	},
	"COMMIT after the first statement, then fn fails": {
		stmt:         "SELECT 1; COMMIT",
		fnReturnsErr: true,
	},
	"COMMIT inside what a nesting scanner calls a comment": {
		stmt:         "/* a /* b */ COMMIT; */ SELECT 1",
		fnReturnsErr: true,
	},
}

// The commit and rollback hooks alone hold the boundary: with the keyword
// guard and the autocommit check switched off, nothing fn wrote persists and
// WithTx never reports success. With every layer on, the same holds.
func TestSQLiteWithTx_HooksHoldTheBoundary(t *testing.T) {
	for _, hooksOnly := range []bool{true, false} {
		for name, tc := range boundaryEscapes {
			t.Run(name+map[bool]string{true: "/hooks only", false: "/all layers"}[hooksOnly], func(t *testing.T) {
				s := newSeededTxStore(t)
				s.txHooksOnly = hooksOnly

				err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
					if err := insertFn("a")(ctx, tx); err != nil {
						return err
					}

					_, _ = tx.ExecContext(ctx, tc.stmt)

					if tc.fnReturnsErr {
						return errTxTest
					}

					return nil
				})

				require.Error(t, err, "WithTx must never report success")

				if tc.fnReturnsErr {
					require.ErrorIs(t, err, errTxTest)
				} else {
					require.ErrorIs(t, err, storage.ErrTxAborted)
				}

				assert.Equal(t, 1, countRows(t, s, "items"), "only the seed row may exist")

				// The connection is clean for the next user of the pool.
				_, err = s.Client.ExecContext(t.Context(), insertItem, "after", "after", 1)
				require.NoError(t, err)
				assert.Equal(t, 2, countRows(t, s, "items"))
			})
		}
	}
}

// WithTx's own COMMIT is never vetoed, including a retry after a deferred
// foreign key failed the first COMMIT attempt.
func TestSQLiteWithTx_HooksAllowTheOwnCommit(t *testing.T) {
	s := newSeededTxStore(t)
	s.txHooksOnly = true

	require.NoError(t, s.WithTx(t.Context(), nil, insertFn("a", "b")))
	assert.Equal(t, 3, countRows(t, s, "items"))

	err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO deferred_children (id, parent_id) VALUES ('c', 'missing')")

		return err
	})
	require.ErrorIs(t, err, storage.ErrForeignKeyViolation)
	require.NotErrorIs(t, err, storage.ErrTxAborted)

	require.NoError(t, s.WithTx(t.Context(), nil, insertFn("c")))
	assert.Equal(t, 4, countRows(t, s, "items"))
}

// No hook outlives WithTx on a pooled connection: after a commit, an error,
// a database-ended transaction, and a panic in fn, a plain autocommitted
// write on the same (only) connection commits normally.
func TestSQLiteWithTx_HooksInactiveAfterRelease(t *testing.T) {
	ends := map[string]func(context.Context, storage.Tx) error{
		"commit": insertFn("x"),
		"error": func(ctx context.Context, tx storage.Tx) error {
			_ = insertFn("x")(ctx, tx)

			return errTxTest
		},
		"database ended it": func(ctx context.Context, tx storage.Tx) error {
			_, _ = tx.ExecContext(ctx, "SELECT 1; ROLLBACK")

			return nil
		},
		"veto": func(ctx context.Context, tx storage.Tx) error {
			_, _ = tx.ExecContext(ctx, "SELECT 1; COMMIT")

			return nil
		},
		"panic": func(ctx context.Context, tx storage.Tx) error {
			_ = insertFn("x")(ctx, tx)

			panic("boom")
		},
	}

	for name, fn := range ends {
		t.Run(name, func(t *testing.T) {
			s := newSeededTxStore(t)

			func() {
				defer func() { _ = recover() }()

				_ = s.WithTx(t.Context(), nil, fn)
			}()

			before := countRows(t, s, "items")

			_, err := s.Client.ExecContext(t.Context(), insertItem, "plain", "plain", 1)
			require.NoError(t, err, "a plain write after WithTx must not be vetoed")

			_, err = s.Client.ExecContext(t.Context(), "BEGIN; INSERT INTO items (id, name, qty) VALUES ('p2','p',1); ROLLBACK")
			require.NoError(t, err)

			assert.Equal(t, before+1, countRows(t, s, "items"))
			assert.Equal(t, 1, s.Client.Stats().OpenConnections, "the connection was reused, not discarded")

			// And a later WithTx on the same connection still works and is
			// still guarded.
			err = s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
				_, _ = tx.ExecContext(ctx, "SELECT 1; COMMIT")

				return errTxTest
			})
			require.ErrorIs(t, err, errTxTest)
			assert.Equal(t, before+1, countRows(t, s, "items"))
		})
	}
}

// RAISE(ROLLBACK) ends the transaction (the rollback hook sees a rollback
// WithTx did not issue), RAISE(ABORT) fails only its statement, with the
// hooks alone.
func TestSQLiteWithTx_HooksTellRaiseRollbackFromAbort(t *testing.T) {
	for _, tc := range []struct {
		action string
		dead   bool
	}{{"ROLLBACK", true}, {"ABORT", false}} {
		t.Run(tc.action, func(t *testing.T) {
			s := newSeededTxStore(t)
			s.txHooksOnly = true

			_, err := s.Client.ExecContext(t.Context(), `CREATE TRIGGER r BEFORE INSERT ON items WHEN NEW.name = 'boom'
				BEGIN SELECT RAISE(`+tc.action+`, 'raised'); END`)
			require.NoError(t, err)

			var afterErr error

			err = s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
				_ = insertFn("a")(ctx, tx)
				_, _ = tx.ExecContext(ctx, "INSERT INTO items (id, name, qty) VALUES ('t', 'boom', 1)")
				_, afterErr = tx.ExecContext(ctx, insertItem, "b", "b", 1)

				return nil
			})

			if tc.dead {
				require.ErrorIs(t, err, storage.ErrTxAborted)
				require.ErrorIs(t, afterErr, storage.ErrTxAborted)
				assert.Equal(t, 1, countRows(t, s, "items"))
			} else {
				require.NoError(t, err)
				require.NoError(t, afterErr)
				assert.Equal(t, 3, countRows(t, s, "items"))
			}
		})
	}
}

// The per-connection hook state is dropped once its connection is closed
// and collected, so a churning pool does not grow the registry.
func TestBoundaryRegistryForgetsClosedConnections(t *testing.T) {
	s := newSeededTxStore(t)

	var raw *sqlite3.SQLiteConn

	conn, err := s.Client.Connx(t.Context())
	require.NoError(t, err)
	require.NoError(t, conn.Raw(func(dc any) error {
		raw, _ = dc.(*sqlite3.SQLiteConn)

		return nil
	}))
	require.NotNil(t, raw)
	require.NotNil(t, boundaryOf(conn))

	// Only a weak reference from here on, so the connection can be collected;
	// weak pointers keep comparing equal after their object is gone.
	key := weak.Make(raw)
	raw = nil

	_, ok := boundaries.Load(key)
	require.True(t, ok, "boundaryOf registered the connection")

	releaseConn(conn, true) // discard: the driver connection is closed
	require.NoError(t, s.Close())

	require.Eventually(t, func() bool {
		runtime.GC()

		_, ok := boundaries.Load(key)

		return !ok
	}, 5*time.Second, 10*time.Millisecond)
}
