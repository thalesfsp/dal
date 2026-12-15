package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/sqlcommon/v4/sqltx"
	"github.com/thalesfsp/dal/v4/storage"
)

var errTxFn = errors.New("tx test: fn failed")

func TestMapError(t *testing.T) {
	tests := []struct {
		code string
		kind error
	}{
		{"23505", storage.ErrUniqueViolation},
		{"23503", storage.ErrForeignKeyViolation},
		{"23514", storage.ErrCheckViolation},
		{"23502", storage.ErrNotNullViolation},
	}

	for _, tt := range tests {
		t.Run(tt.code, func(t *testing.T) {
			pqErr := &pq.Error{Code: pqerror.Code(tt.code), Constraint: "c_" + tt.code, Message: "violation"}
			err := mapError(fmt.Errorf("exec: %w", pqErr))

			require.ErrorIs(t, err, tt.kind)

			var ce *storage.ConstraintError
			require.ErrorAs(t, err, &ce)
			assert.Equal(t, "c_"+tt.code, ce.Constraint)

			var got *pq.Error
			require.ErrorAs(t, err, &got, "driver error stays reachable")
			assert.Same(t, pqErr, got)
		})
	}

	retryable := []struct {
		code string
		kind error
	}{
		{"40001", storage.ErrSerializationFailure},
		{"40P01", storage.ErrDeadlock},
	}

	for _, tt := range retryable {
		t.Run(tt.code+" is retryable, not a constraint", func(t *testing.T) {
			pqErr := &pq.Error{Code: pqerror.Code(tt.code), Message: "retry me"}
			err := mapError(pqErr)

			require.ErrorIs(t, err, tt.kind)

			var got *pq.Error
			require.ErrorAs(t, err, &got, "driver error stays reachable")
			assert.Same(t, pqErr, got)

			var ce *storage.ConstraintError
			assert.NotErrorAs(t, err, &ce)
		})
	}

	t.Run("other pq codes pass through unchanged", func(t *testing.T) {
		pqErr := &pq.Error{Code: pqerror.ReadOnlySQLTransaction}
		assert.Same(t, pqErr, mapError(pqErr))
	})

	t.Run("non-pq error passes through unchanged", func(t *testing.T) {
		assert.Same(t, errTxFn, mapError(errTxFn))
	})
}

//////
// Fake driver: a connector whose transactions are fully scripted, standing
// in for a postgres server so commit-time errors and options are observable.
//////

type fakeState struct {
	mu          sync.Mutex
	beginErr    error
	commitErr   error
	rollbackErr error
	opts        []driver.TxOptions
	execs       []string
	execErr     func(query string) error // nil: every exec succeeds
	noRows      bool                     // queries return an empty result set
	commits     int
	rollbacks   int
}

func (s *fakeState) rollbackCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.rollbacks
}

type fakeConnector struct{ s *fakeState }

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) { return &fakeConn{s: c.s}, nil }
func (c fakeConnector) Driver() driver.Driver                        { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return nil, errors.New("use the connector") }

type fakeConn struct{ s *fakeState }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *fakeConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()

	if c.s.beginErr != nil {
		return nil, c.s.beginErr
	}

	c.s.opts = append(c.s.opts, opts)

	return &fakeTx{s: c.s}, nil
}

func (c *fakeConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()

	c.s.execs = append(c.s.execs, query)

	if c.s.execErr != nil {
		if err := c.s.execErr(query); err != nil {
			return nil, err
		}
	}

	return driver.RowsAffected(1), nil
}

func (c *fakeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()

	return &fakeRows{done: c.s.noRows}, nil
}

// fakeRows yields a single row with a single column holding 1.
type fakeRows struct{ done bool }

func (r *fakeRows) Columns() []string { return []string{"n"} }
func (r *fakeRows) Close() error      { return nil }

func (r *fakeRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}

	r.done = true
	dest[0] = int64(1)

	return nil
}

type fakeTx struct{ s *fakeState }

func (t *fakeTx) Commit() error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()

	t.s.commits++

	return t.s.commitErr
}

func (t *fakeTx) Rollback() error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()

	t.s.rollbacks++

	return t.s.rollbackErr
}

// newFakePostgres returns a Postgres whose client speaks to the fake driver
// under the "postgres" bind type.
func newFakePostgres(t *testing.T, s *fakeState) *Postgres {
	t.Helper()

	db := sqlx.NewDb(sql.OpenDB(fakeConnector{s: s}), Name)
	t.Cleanup(func() { _ = db.Close() })

	return &Postgres{Client: db}
}

func TestPostgresWithTx_CommitTimeErrorIsTyped(t *testing.T) {
	s := &fakeState{commitErr: &pq.Error{Code: "23503", Constraint: "child_parent_fk"}}
	p := newFakePostgres(t, s)

	err := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.ExecContext(ctx, tx.Rebind("INSERT INTO child (id) VALUES (?)"), "c")

		return err
	})

	require.ErrorIs(t, err, storage.ErrForeignKeyViolation)

	var ce *storage.ConstraintError
	require.ErrorAs(t, err, &ce)
	assert.Equal(t, "child_parent_fk", ce.Constraint)

	var pqErr *pq.Error
	require.ErrorAs(t, err, &pqErr)
	assert.Equal(t, pqerror.ForeignKeyViolation, pqErr.Code)

	assert.Equal(t, 1, s.commits)
	assert.Equal(t, []string{"INSERT INTO child (id) VALUES ($1)"}, s.execs)
}

func TestPostgresWithTx_RebindUsesDollarPlaceholders(t *testing.T) {
	p := newFakePostgres(t, &fakeState{})

	var got string

	require.NoError(t, p.WithTx(t.Context(), nil, func(_ context.Context, tx storage.Tx) error {
		got = tx.Rebind("SELECT * FROM t WHERE a = ? AND b = ?")

		return nil
	}))

	assert.Equal(t, "SELECT * FROM t WHERE a = $1 AND b = $2", got)
}

func TestPostgresWithTx_PassesOptionsToDriver(t *testing.T) {
	s := &fakeState{}
	p := newFakePostgres(t, s)
	noop := func(context.Context, storage.Tx) error { return nil }

	require.NoError(t, p.WithTx(t.Context(), nil, noop))
	require.NoError(t, p.WithTx(t.Context(), &storage.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true}, noop))

	require.Len(t, s.opts, 2)
	assert.Equal(t, driver.TxOptions{}, s.opts[0], "nil opts are the driver defaults")
	assert.Equal(t, driver.IsolationLevel(sql.LevelSerializable), s.opts[1].Isolation)
	assert.True(t, s.opts[1].ReadOnly)
	assert.Equal(t, 2, s.commits)
}

func TestPostgresWithTx_FailurePaths(t *testing.T) {
	t.Run("nil fn starts nothing", func(t *testing.T) {
		s := &fakeState{}
		require.ErrorIs(t, newFakePostgres(t, s).WithTx(t.Context(), nil, nil), sqltx.ErrNilFunc)
		assert.Empty(t, s.opts)
	})

	t.Run("begin error", func(t *testing.T) {
		s := &fakeState{beginErr: errors.New("server gone")}
		err := newFakePostgres(t, s).WithTx(t.Context(), nil, func(context.Context, storage.Tx) error {
			t.Fatal("fn must not run")

			return nil
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "begin transaction")
	})

	t.Run("fn error rolls back", func(t *testing.T) {
		s := &fakeState{}
		err := newFakePostgres(t, s).WithTx(t.Context(), nil, func(context.Context, storage.Tx) error { return errTxFn })
		assert.Same(t, errTxFn, err)
		assert.Equal(t, 0, s.commits)
		assert.Equal(t, 1, s.rollbacks)
	})

	t.Run("rollback failure is joined", func(t *testing.T) {
		rbErr := errors.New("rollback failed")
		s := &fakeState{rollbackErr: rbErr}
		err := newFakePostgres(t, s).WithTx(t.Context(), nil, func(context.Context, storage.Tx) error { return errTxFn })
		require.ErrorIs(t, err, errTxFn)
		require.ErrorIs(t, err, rbErr)
	})

	t.Run("cancelled context: already rolled back is not a rollback error", func(t *testing.T) {
		s := &fakeState{}
		ctx, cancel := context.WithCancel(t.Context())

		err := newFakePostgres(t, s).WithTx(ctx, nil, func(ctx context.Context, tx storage.Tx) error {
			cancel()

			// Wait until database/sql has rolled back on its own, so WithTx's
			// rollback deterministically meets sql.ErrTxDone.
			for deadline := time.Now().Add(5 * time.Second); s.rollbackCount() == 0; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					return errors.New("database/sql never rolled back")
				}
			}

			_, err := tx.ExecContext(ctx, "INSERT INTO t VALUES (1)")

			return err
		})

		require.ErrorIs(t, err, context.Canceled)
		assert.NotErrorIs(t, err, sql.ErrTxDone, "database/sql's own rollback must not surface as an error")
		assert.Equal(t, 0, s.commits)
		assert.Equal(t, 1, s.rollbackCount())
	})
}

//////
// Postgres adapter against the embedded SQLite driver (see
// postgres_sqlite_test.go): commit, rollback, and panic on a real database.
//////

func newSQLiteTxStorage(t *testing.T) *Postgres {
	t.Helper()

	str := newSQLiteStorage(t)
	_, err := str.Client.ExecContext(t.Context(), "CREATE TABLE tx_items (id TEXT PRIMARY KEY, name TEXT NOT NULL)")
	require.NoError(t, err)

	return str
}

func txItemCount(t *testing.T, p *Postgres) int {
	t.Helper()

	var n int
	require.NoError(t, p.Client.GetContext(t.Context(), &n, "SELECT COUNT(*) FROM tx_items"))

	return n
}

func insertTxItems(ids ...string) func(context.Context, storage.Tx) error {
	return func(ctx context.Context, tx storage.Tx) error {
		for _, id := range ids {
			if _, err := tx.ExecContext(ctx, tx.Rebind("INSERT INTO tx_items (id, name) VALUES (?, ?)"), id, "n-"+id); err != nil {
				return err
			}
		}

		return nil
	}
}

func TestPostgresWithTx_SQLite_Commit(t *testing.T) {
	p := newSQLiteTxStorage(t)

	require.NoError(t, p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		if err := insertTxItems("a", "b")(ctx, tx); err != nil {
			return err
		}

		var ids []string
		if err := tx.SelectContext(ctx, &ids, "SELECT id FROM tx_items ORDER BY id"); err != nil {
			return err
		}

		assert.Equal(t, []string{"a", "b"}, ids)

		var name string
		if err := tx.GetContext(ctx, &name, tx.Rebind("SELECT name FROM tx_items WHERE id = ?"), "b"); err != nil {
			return err
		}

		assert.Equal(t, "n-b", name)

		return nil
	}))

	assert.Equal(t, 2, txItemCount(t, p))
}

// Negative control: two writes then an error leave zero rows.
func TestPostgresWithTx_SQLite_RollbackOnErrorLeavesZeroRows(t *testing.T) {
	p := newSQLiteTxStorage(t)

	err := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		if err := insertTxItems("a", "b")(ctx, tx); err != nil {
			return err
		}

		return fmt.Errorf("wrapped: %w", errTxFn)
	})

	require.ErrorIs(t, err, errTxFn)
	assert.Equal(t, 0, txItemCount(t, p))
}

// Negative control: a panic rolls back and re-panics with the same value.
func TestPostgresWithTx_SQLite_RollbackOnPanicLeavesZeroRows(t *testing.T) {
	p := newSQLiteTxStorage(t)

	want := "boom"

	func() {
		defer func() {
			assert.Equal(t, want, recover())
		}()

		_ = p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			if err := insertTxItems("a")(ctx, tx); err != nil {
				return err
			}

			panic(want)
		})

		t.Fatal("WithTx must re-panic")
	}()

	assert.Equal(t, 0, txItemCount(t, p))
}

func TestPostgresWithTx_ThroughStorageWithTx(t *testing.T) {
	p := newSQLiteTxStorage(t)

	require.NoError(t, storage.WithTx(t.Context(), p, nil, insertTxItems("a")))
	assert.Equal(t, 1, txItemCount(t, p))
}

// GateBraid maps different unique constraints to different errors, so the
// constraint name must survive the transaction plumbing.
func TestPostgresWithTx_TwoUniqueKeysAreDistinguishable(t *testing.T) {
	s := &fakeState{execErr: func(query string) error {
		switch query {
		case "INSERT email":
			return &pq.Error{Code: pqerror.UniqueViolation, Constraint: "users_email_key"}
		case "INSERT handle":
			return &pq.Error{Code: pqerror.UniqueViolation, Constraint: "users_handle_key"}
		default:
			return nil
		}
	}}
	p := newFakePostgres(t, s)

	constraintOf := func(query string) string {
		err := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			_, err := tx.ExecContext(ctx, query)

			return err
		})
		require.ErrorIs(t, err, storage.ErrUniqueViolation)

		var ce *storage.ConstraintError
		require.ErrorAs(t, err, &ce)

		var pqErr *pq.Error
		require.ErrorAs(t, err, &pqErr)

		return ce.Constraint
	}

	assert.Equal(t, "users_email_key", constraintOf("INSERT email"))
	assert.Equal(t, "users_handle_key", constraintOf("INSERT handle"))
	assert.Equal(t, 2, s.rollbacks)
}

func TestPostgresWithTx_ReadOnlyRepeatableReadReachesDriver(t *testing.T) {
	s := &fakeState{}
	p := newFakePostgres(t, s)

	require.NoError(t, p.WithTx(t.Context(), &storage.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead},
		func(context.Context, storage.Tx) error { return nil }))

	require.Len(t, s.opts, 1)
	assert.Equal(t, driver.TxOptions{Isolation: driver.IsolationLevel(sql.LevelRepeatableRead), ReadOnly: true}, s.opts[0])
}

func TestPostgresWithTx_RetryableErrorsAreTyped(t *testing.T) {
	for _, tt := range []struct {
		code pqerror.Code
		kind error
	}{
		{pqerror.TRSerializationFailure, storage.ErrSerializationFailure},
		{pqerror.TRDeadlockDetected, storage.ErrDeadlock},
	} {
		t.Run(string(tt.code)+" in a statement", func(t *testing.T) {
			pqErr := &pq.Error{Code: tt.code}
			s := &fakeState{execErr: func(string) error { return pqErr }}

			err := newFakePostgres(t, s).WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
				_, err := tx.ExecContext(ctx, "UPDATE t SET n = n + 1")

				return err
			})

			require.ErrorIs(t, err, tt.kind)

			var got *pq.Error
			require.ErrorAs(t, err, &got)
			assert.Same(t, pqErr, got)
			assert.Equal(t, 0, s.commits)
			assert.Equal(t, 1, s.rollbacks)
		})

		t.Run(string(tt.code)+" at commit", func(t *testing.T) {
			pqErr := &pq.Error{Code: tt.code}
			s := &fakeState{commitErr: pqErr}

			err := newFakePostgres(t, s).WithTx(t.Context(), nil, func(context.Context, storage.Tx) error { return nil })

			require.ErrorIs(t, err, tt.kind)

			var got *pq.Error
			require.ErrorAs(t, err, &got)
			assert.Same(t, pqErr, got)
		})
	}
}

func TestPostgresWithTx_GetContextNoRows(t *testing.T) {
	s := &fakeState{noRows: true}

	var n int

	err := newFakePostgres(t, s).WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		return tx.GetContext(ctx, &n, "SELECT n FROM t WHERE id = $1", "missing")
	})

	require.ErrorIs(t, err, storage.ErrNoRows)
	require.ErrorIs(t, err, sql.ErrNoRows)
	assert.Equal(t, 1, s.rollbacks, "the caller's error rolls the unit back")
}

// A COMMIT sent through tx would end the unit early, so a later panic or
// error could no longer undo the work. It is rejected before it is sent.
func TestPostgresWithTx_RejectsTransactionControl(t *testing.T) {
	for _, stmt := range []string{"COMMIT", "/* x */ commit;", "  Commit", "END", "ROLLBACK", "ABORT", "BEGIN", "START TRANSACTION"} {
		t.Run(stmt, func(t *testing.T) {
			p := newSQLiteTxStorage(t)

			var ctlErr error

			func() {
				defer func() { assert.Equal(t, "boom", recover()) }()

				_ = p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
					if err := insertTxItems("a")(ctx, tx); err != nil {
						return err
					}

					_, ctlErr = tx.ExecContext(ctx, stmt)

					panic("boom")
				})
			}()

			require.ErrorIs(t, ctlErr, storage.ErrTxControlStatement)
			assert.Equal(t, 0, txItemCount(t, p))
		})
	}

	t.Run("the fake driver never sees it", func(t *testing.T) {
		s := &fakeState{}
		p := newFakePostgres(t, s)

		err := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			_, err := tx.ExecContext(ctx, "-- done\nCOMMIT")

			return err
		})

		require.ErrorIs(t, err, storage.ErrTxControlStatement)
		assert.Empty(t, s.execs)
		assert.Equal(t, 0, s.commits)
		assert.Equal(t, 1, s.rollbacks)
	})

	t.Run("savepoints are allowed", func(t *testing.T) {
		s := &fakeState{}
		p := newFakePostgres(t, s)

		require.NoError(t, p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			for _, q := range []string{"SAVEPOINT s", "ROLLBACK TO SAVEPOINT s", "RELEASE SAVEPOINT s"} {
				if _, err := tx.ExecContext(ctx, q); err != nil {
					return err
				}
			}

			return nil
		}))
		assert.Equal(t, []string{"SAVEPOINT s", "ROLLBACK TO SAVEPOINT s", "RELEASE SAVEPOINT s"}, s.execs)
	})
}

// The keyword guard is best-effort, not a security boundary, but it reads the
// leading comments as postgres does: a byte order mark is skipped, `--` ends
// at a carriage return too, and block comments nest.
func TestPostgresWithTx_KeywordGuardReadsCommentsAsPostgres(t *testing.T) {
	for _, stmt := range []string{"-- note\rCOMMIT", "\xef\xbb\xbfCOMMIT", "/* a /* b */ */ END"} {
		t.Run(fmt.Sprintf("%q rejected", stmt), func(t *testing.T) {
			s := &fakeState{}
			p := newFakePostgres(t, s)

			err := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
				_, err := tx.ExecContext(ctx, stmt)

				return err
			})

			require.ErrorIs(t, err, storage.ErrTxControlStatement)
			assert.Empty(t, s.execs)
			assert.Equal(t, 0, s.commits)
		})
	}

	t.Run("a COMMIT inside a nested comment is allowed", func(t *testing.T) {
		s := &fakeState{}
		p := newFakePostgres(t, s)
		stmt := "/* outer /* inner */ COMMIT */ SELECT 1"

		require.NoError(t, p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			_, err := tx.ExecContext(ctx, stmt)

			return err
		}))
		assert.Equal(t, []string{stmt}, s.execs)
		assert.Equal(t, 1, s.commits)
	})
}
