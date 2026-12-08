//go:build cgo

package sqlite

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v3/storage"
)

// newSeededTxStore returns a one-connection store with item "dup" committed.
func newSeededTxStore(t *testing.T) *SQLite {
	t.Helper()

	s := newTxStore(t)
	s.Client.SetMaxOpenConns(1)
	require.NoError(t, s.WithTx(t.Context(), nil, insertFn("dup")))

	return s
}

// A statement whose conflict clause or trigger ends the transaction leaves
// the connection in autocommit mode. A later statement in fn must not run
// (it would autocommit), and WithTx must never report success.
func TestSQLiteWithTx_StatementThatEndsTheTransaction(t *testing.T) {
	enders := map[string]struct {
		setup string
		stmt  string
	}{
		"INSERT OR ROLLBACK conflict": {
			stmt: "INSERT OR ROLLBACK INTO items (id, name, qty) VALUES ('dup', 'x', 1)",
		},
		"trigger RAISE(ROLLBACK)": {
			setup: `CREATE TRIGGER rb BEFORE INSERT ON items WHEN NEW.name = 'boom'
				BEGIN SELECT RAISE(ROLLBACK, 'rolled back by trigger'); END`,
			stmt: "INSERT INTO items (id, name, qty) VALUES ('t', 'boom', 1)",
		},
	}

	for name, tc := range enders {
		for _, fnReturnsErr := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/fn returns error=%v", name, fnReturnsErr), func(t *testing.T) {
				s := newSeededTxStore(t)

				if tc.setup != "" {
					_, err := s.Client.ExecContext(t.Context(), tc.setup)
					require.NoError(t, err)
				}

				var enderErr, afterErr error

				err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
					if err := insertFn("a")(ctx, tx); err != nil {
						return err
					}

					_, enderErr = tx.ExecContext(ctx, tc.stmt) // swallowed

					_, afterErr = tx.ExecContext(ctx, insertItem, "b", "b", 1)

					if fnReturnsErr {
						return errTxTest
					}

					return nil
				})

				var se sqlite3.Error
				require.ErrorAs(t, enderErr, &se)
				require.ErrorIs(t, afterErr, storage.ErrTxAborted, "the statement after the end must not run")
				require.ErrorIs(t, err, storage.ErrTxAborted)

				if fnReturnsErr {
					require.ErrorIs(t, err, errTxTest)
				}

				assert.Equal(t, 1, countRows(t, s, "items"), "only the seed row may exist")
				require.NoError(t, s.WithTx(t.Context(), nil, insertFn("after")), "connection usable afterwards")
				assert.Equal(t, 2, countRows(t, s, "items"))
			})
		}
	}
}

// RAISE(ABORT) fails only the statement: the transaction stays open, so the
// Tx is not marked dead and fn can carry on and commit.
func TestSQLiteWithTx_RaiseAbortKeepsTheTransaction(t *testing.T) {
	s := newSeededTxStore(t)

	_, err := s.Client.ExecContext(t.Context(), `CREATE TRIGGER ab BEFORE INSERT ON items WHEN NEW.name = 'boom'
		BEGIN SELECT RAISE(ABORT, 'statement aborted by trigger'); END`)
	require.NoError(t, err)

	var abortErr error

	require.NoError(t, s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		if err := insertFn("a")(ctx, tx); err != nil {
			return err
		}

		_, abortErr = tx.ExecContext(ctx, "INSERT INTO items (id, name, qty) VALUES ('t', 'boom', 1)")

		return insertFn("b")(ctx, tx)
	}))

	require.ErrorContains(t, abortErr, "statement aborted by trigger")
	assert.NotErrorIs(t, abortErr, storage.ErrTxAborted)
	assert.Equal(t, 3, countRows(t, s, "items"))
}

// Transaction control is rejected before it is sent, in any spelling.
func TestSQLiteWithTx_RejectsTransactionControl(t *testing.T) {
	for _, stmt := range []string{"COMMIT", "/* x */ commit;", "  Commit", "END", "ROLLBACK", "BEGIN"} {
		t.Run(stmt, func(t *testing.T) {
			s := newSeededTxStore(t)

			var ctlErr error

			func() {
				defer func() { assert.Equal(t, "boom", recover()) }()

				_ = s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
					if err := insertFn("a")(ctx, tx); err != nil {
						return err
					}

					_, ctlErr = tx.ExecContext(ctx, stmt)

					panic("boom")
				})
			}()

			require.ErrorIs(t, ctlErr, storage.ErrTxControlStatement)
			assert.Equal(t, 1, countRows(t, s, "items"), "the insert before the control statement rolled back")
		})
	}
}

// Savepoints are how fn undoes part of its work; they stay allowed.
func TestSQLiteWithTx_SavepointsAllowed(t *testing.T) {
	s := newSeededTxStore(t)

	require.NoError(t, s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		for _, step := range []func() error{
			func() error { return insertFn("a")(ctx, tx) },
			func() error { _, err := tx.ExecContext(ctx, "SAVEPOINT s"); return err },
			func() error { return insertFn("b")(ctx, tx) },
			func() error { _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT s"); return err },
			func() error { _, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT s"); return err },
		} {
			if err := step(); err != nil {
				return err
			}
		}

		return nil
	}))

	assert.Equal(t, 2, countRows(t, s, "items"), "dup and a; b was rolled back to the savepoint")
}

// A multi-statement string is not inspected by the keyword check, but the
// commit hook vetoes the COMMIT it smuggles in (SQLite rolls back instead),
// and the Tx is dead afterwards.
func TestSQLiteWithTx_MultiStatementCommitIsCaught(t *testing.T) {
	s := newSeededTxStore(t)

	var smuggleErr, afterErr error

	err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		_, smuggleErr = tx.ExecContext(ctx, "SELECT 1; COMMIT")
		_, afterErr = tx.ExecContext(ctx, insertItem, "b", "b", 1)

		return nil
	})

	var se sqlite3.Error
	require.ErrorAs(t, smuggleErr, &se)
	require.Equal(t, sqlite3.ErrConstraintCommitHook, se.ExtendedCode)
	require.ErrorIs(t, afterErr, storage.ErrTxAborted)
	require.ErrorIs(t, err, storage.ErrTxAborted)
	assert.Equal(t, 1, countRows(t, s, "items"))
}

// Two goroutines in fn, released together by a barrier: one ends the
// transaction while the other keeps inserting. Whatever the interleaving,
// nothing persists and WithTx reports the abort; every insert either ran
// inside the transaction (and was rolled back with it) or was refused with
// ErrTxAborted. An insert that slipped in between the end and the dead flag
// would autocommit and be vetoed by the commit hook, failing with another
// error, which the test counts. Run under -race (make test), this also
// exercises the Tx and hook state from two goroutines.
//
// The Tx mutex is what closes that window, and the barrier makes the test
// reach it: with the mutex removed, an insert gets in and this fails (seen in
// every one of five -count runs). Hitting it stays probabilistic; the commit
// hook keeps the data safe if it ever opens.
func TestSQLiteWithTx_ConcurrentInsertsAroundAbortNeverPersist(t *testing.T) {
	var refusedTotal int32

	for range 50 {
		s := newSeededTxStore(t)

		var refused, others atomic.Int32

		err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			var wg sync.WaitGroup

			start := make(chan struct{})

			wg.Go(func() {
				<-start

				for i := range 100 {
					_, err := tx.ExecContext(ctx, insertItem, fmt.Sprintf("b%d", i), "b", 1)

					switch {
					case errors.Is(err, storage.ErrTxAborted):
						refused.Add(1)
					case err != nil:
						others.Add(1)
					}
				}
			})

			wg.Go(func() {
				<-start

				_, _ = tx.ExecContext(ctx, "INSERT OR ROLLBACK INTO items (id, name, qty) VALUES ('dup', 'x', 1)")
			})

			close(start)
			wg.Wait()

			return nil
		})

		require.ErrorIs(t, err, storage.ErrTxAborted)
		require.Equal(t, 1, countRows(t, s, "items"), "no insert may persist after the transaction ended")
		require.Zero(t, others.Load(), "an insert fails only by being refused after the end")

		refusedTotal += refused.Load()
	}

	// The barrier makes the two goroutines overlap: across the runs, inserts
	// were refused after the end, not all finished before it started.
	require.Positive(t, refusedTotal, "the goroutines never overlapped")
}

// Finding 1a: a pooled connection already inside a transaction makes BEGIN
// fail. That connection must be discarded, never handed back to the pool.
func TestSQLiteWithTx_BeginFailureOnDirtyConnDiscardsIt(t *testing.T) {
	for _, opts := range []*storage.TxOptions{nil, {ReadOnly: true}} {
		t.Run(fmt.Sprintf("readOnly=%v", opts != nil), func(t *testing.T) {
			s := newTxStore(t)
			s.Client.SetMaxOpenConns(1)

			_, err := s.Client.ExecContext(t.Context(), "BEGIN")
			require.NoError(t, err)

			err = s.WithTx(t.Context(), opts, insertFn("x"))
			require.ErrorContains(t, err, "cannot start a transaction within a transaction")
			assert.Equal(t, 0, s.Client.Stats().OpenConnections, "the dirty connection must be closed, not pooled")

			// A fresh connection: not inside a transaction, query_only off.
			require.NoError(t, s.WithTx(t.Context(), nil, insertFn("after")))
			assert.Equal(t, 1, countRows(t, s, "items"))
		})
	}
}

// Finding 1b: fn changing the options it was given must not change how
// WithTx cleans up.
func TestSQLiteWithTx_OptionsSnapshotAtStart(t *testing.T) {
	s := newTxStore(t)
	s.Client.SetMaxOpenConns(1)

	opts := &storage.TxOptions{ReadOnly: true}

	require.NoError(t, s.WithTx(t.Context(), opts, func(context.Context, storage.Tx) error {
		opts.ReadOnly = false

		return nil
	}))

	var queryOnly int
	require.NoError(t, s.Client.GetContext(t.Context(), &queryOnly, "PRAGMA query_only"))
	assert.Equal(t, 0, queryOnly, "query_only must be reset even though fn cleared ReadOnly")

	_, err := s.Client.ExecContext(t.Context(), insertItem, "after", "after", 1)
	require.NoError(t, err)
}

// Finding 3: an FK action implemented as a trigger (ON DELETE RESTRICT)
// reports SQLITE_CONSTRAINT_TRIGGER; it is still a foreign key violation.
func TestSQLiteWithTx_RestrictForeignKeyIsTyped(t *testing.T) {
	s := newTxStore(t)

	_, err := s.Client.ExecContext(t.Context(), `
		CREATE TABLE restrict_children (
			id        TEXT PRIMARY KEY,
			parent_id TEXT REFERENCES parents(id) ON DELETE RESTRICT
		);
		INSERT INTO parents (id) VALUES ('p');
		INSERT INTO restrict_children (id, parent_id) VALUES ('c', 'p');`)
	require.NoError(t, err)

	err = s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM parents WHERE id = ?", "p")

		return err
	})

	require.ErrorIs(t, err, storage.ErrForeignKeyViolation)

	var ce *storage.ConstraintError
	require.ErrorAs(t, err, &ce)

	var se sqlite3.Error
	require.ErrorAs(t, err, &se)
	assert.Equal(t, sqlite3.ErrConstraintTrigger, se.ExtendedCode)
	assert.Equal(t, 1, countRows(t, s, "parents"))
}

// A trigger-raised error that is not a foreign key stays untyped.
func TestMapError_TriggerErrorOtherThanForeignKeyPassesThrough(t *testing.T) {
	se := sqlite3.Error{Code: sqlite3.ErrConstraint, ExtendedCode: sqlite3.ErrConstraintTrigger}
	err := mapError(se)
	assert.False(t, errors.Is(err, storage.ErrForeignKeyViolation))
}

// Only SQLite's own foreign key message is a foreign key violation; a custom
// trigger whose message merely contains it is not.
func TestSQLiteWithTx_TriggerMessageContainingForeignKeyTextIsNotTyped(t *testing.T) {
	s := newSeededTxStore(t)

	_, err := s.Client.ExecContext(t.Context(), `CREATE TRIGGER fkish BEFORE INSERT ON items WHEN NEW.name = 'boom'
		BEGIN SELECT RAISE(ABORT, 'custom: FOREIGN KEY constraint failed'); END`)
	require.NoError(t, err)

	err = s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO items (id, name, qty) VALUES ('t', 'boom', 1)")

		return err
	})

	var se sqlite3.Error
	require.ErrorAs(t, err, &se)
	require.Equal(t, sqlite3.ErrConstraintTrigger, se.ExtendedCode, "the premise: SQLite reports it as a trigger constraint")
	assert.NotErrorIs(t, err, storage.ErrForeignKeyViolation)

	var ce *storage.ConstraintError
	assert.NotErrorAs(t, err, &ce)
}
