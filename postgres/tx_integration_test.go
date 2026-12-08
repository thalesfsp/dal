package postgres

// Integration tests for WithTx against a real postgres server. They run only
// in CI's `make test-integration` step (ENVIRONMENT=integration, POSTGRES_HOST
// set, no -short), like the rest of this package's E2E suite.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/v3/internal/shared"
	"github.com/thalesfsp/dal/v3/storage"
)

// newPostgresTxIntegration connects to POSTGRES_HOST and creates a parent
// and a child table unique to the test, dropped on cleanup.
func newPostgresTxIntegration(t *testing.T) (*Postgres, string) {
	t.Helper()

	if testing.Short() || !shared.IsEnvironment(shared.Integration) {
		t.Skip("Skipping test. Not in e2e " + shared.Integration + " environment.")
	}

	host := os.Getenv("POSTGRES_HOST")
	if host == "" {
		t.Fatal("POSTGRES_HOST is not set")
	}

	ctx, cancel := context.WithTimeout(t.Context(), shared.DefaultTimeout)
	defer cancel()

	p, err := New(ctx, host)
	require.NoError(t, err)

	t.Cleanup(func() { _ = p.Close() })

	table := fmt.Sprintf("dal_tx_it_%d", time.Now().UnixNano())

	_, err = p.Client.ExecContext(ctx, fmt.Sprintf(`
		CREATE TABLE %[1]s (id TEXT PRIMARY KEY, name TEXT NOT NULL);
		CREATE TABLE %[1]s_child (
			id        TEXT PRIMARY KEY,
			parent_id TEXT REFERENCES %[1]s(id) DEFERRABLE INITIALLY DEFERRED
		)`, table))
	require.NoError(t, err)

	t.Cleanup(func() {
		_, _ = p.Client.ExecContext(context.Background(),
			fmt.Sprintf("DROP TABLE IF EXISTS %[1]s_child; DROP TABLE IF EXISTS %[1]s", table))
	})

	return p, table
}

func pgCount(t *testing.T, p *Postgres, table string) int {
	t.Helper()

	var n int
	require.NoError(t, p.Client.GetContext(t.Context(), &n, "SELECT COUNT(*) FROM "+table))

	return n
}

func pgInsert(table string, ids ...string) func(context.Context, storage.Tx) error {
	return func(ctx context.Context, tx storage.Tx) error {
		for _, id := range ids {
			q := tx.Rebind("INSERT INTO " + table + " (id, name) VALUES (?, ?)")
			if _, err := tx.ExecContext(ctx, q, id, "n-"+id); err != nil {
				return err
			}
		}

		return nil
	}
}

func TestPostgresWithTx_Integration(t *testing.T) {
	t.Run("commit with FOR UPDATE", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		require.NoError(t, p.WithTx(t.Context(), &storage.TxOptions{Isolation: sql.LevelSerializable},
			func(ctx context.Context, tx storage.Tx) error {
				if err := pgInsert(table, "a", "b")(ctx, tx); err != nil {
					return err
				}

				var id string

				return tx.GetContext(ctx, &id, "SELECT id FROM "+table+" WHERE id = $1 FOR UPDATE", "a")
			}))

		assert.Equal(t, 2, pgCount(t, p, table))
	})

	t.Run("rollback on error leaves zero rows", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		err := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			if err := pgInsert(table, "a", "b")(ctx, tx); err != nil {
				return err
			}

			return errTxFn
		})

		require.ErrorIs(t, err, errTxFn)
		assert.Equal(t, 0, pgCount(t, p, table))
	})

	t.Run("panic rolls back and re-panics", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		func() {
			defer func() { assert.Equal(t, "boom", recover()) }()

			_ = p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
				if err := pgInsert(table, "a")(ctx, tx); err != nil {
					return err
				}

				panic("boom")
			})

			t.Fatal("WithTx must re-panic")
		}()

		assert.Equal(t, 0, pgCount(t, p, table))
	})

	t.Run("deferred foreign key fails at commit", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		var insideErr error

		err := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			_, insideErr = tx.ExecContext(ctx, "INSERT INTO "+table+"_child (id, parent_id) VALUES ($1, $2)", "c", "missing")

			return insideErr
		})

		require.NoError(t, insideErr, "a deferred FK is only checked at COMMIT, so the INSERT itself succeeds")
		require.ErrorIs(t, err, storage.ErrForeignKeyViolation)

		var ce *storage.ConstraintError
		require.ErrorAs(t, err, &ce)
		assert.NotEmpty(t, ce.Constraint)
		assert.Equal(t, 0, pgCount(t, p, table+"_child"))
	})

	t.Run("16 goroutines race one key at read committed", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		const workers = 16

		var (
			start   = make(chan struct{})
			wg      sync.WaitGroup
			results = make([]error, workers)
		)

		for i := range workers {
			wg.Go(func() {
				<-start

				results[i] = p.WithTx(t.Context(), &storage.TxOptions{Isolation: sql.LevelReadCommitted},
					pgInsert(table, "same"))
			})
		}

		close(start)
		wg.Wait()

		committed, unique := 0, 0

		for _, err := range results {
			if err == nil {
				committed++

				continue
			}

			var pqErr *pq.Error
			if errors.Is(err, storage.ErrUniqueViolation) && errors.As(err, &pqErr) && pqErr.Code == pqerror.UniqueViolation {
				unique++

				continue
			}

			t.Errorf("unexpected error (want 23505 unique violation): %v", err)
		}

		assert.Equal(t, 1, committed)
		assert.Equal(t, workers-1, unique)
		assert.Equal(t, 1, pgCount(t, p, table))
	})

	t.Run("serialization failure is typed and keeps 40001", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		serializable := &storage.TxOptions{Isolation: sql.LevelSerializable}

		var (
			aRead, bRead, aDone = make(chan struct{}), make(chan struct{}), make(chan struct{})
			wg                  sync.WaitGroup
			aErr                error
		)

		readAll := func(ctx context.Context, tx storage.Tx) error {
			var n int

			return tx.GetContext(ctx, &n, "SELECT COUNT(*) FROM "+table)
		}

		// Classic write skew: both read the whole table, then each inserts.
		wg.Go(func() {
			defer close(aDone)

			aErr = p.WithTx(t.Context(), serializable, func(ctx context.Context, tx storage.Tx) error {
				err := readAll(ctx, tx)
				close(aRead) // always, so B never waits forever

				if err != nil {
					return err
				}

				<-bRead

				return pgInsert(table, "a")(ctx, tx)
			})
		})

		bErr := p.WithTx(t.Context(), serializable, func(ctx context.Context, tx storage.Tx) error {
			<-aRead

			err := readAll(ctx, tx)
			close(bRead) // always, so A never waits forever

			if err != nil {
				return err
			}

			<-aDone

			return pgInsert(table, "b")(ctx, tx)
		})

		wg.Wait()
		require.NoError(t, aErr)

		require.ErrorIs(t, bErr, storage.ErrSerializationFailure)
		assert.NotErrorIs(t, bErr, storage.ErrDeadlock)

		var pqErr *pq.Error
		require.ErrorAs(t, bErr, &pqErr)
		assert.Equal(t, pqerror.TRSerializationFailure, pqErr.Code)

		var ce *storage.ConstraintError
		assert.NotErrorAs(t, bErr, &ce, "a serialization failure is not a constraint violation")
		assert.Equal(t, 1, pgCount(t, p, table))
	})

	t.Run("read-only repeatable read", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		require.NoError(t, p.WithTx(t.Context(), nil, pgInsert(table, "a")))

		opts := &storage.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead}

		err := p.WithTx(t.Context(), opts, func(ctx context.Context, tx storage.Tx) error {
			var level, readOnly string
			if err := tx.GetContext(ctx, &level, "SHOW transaction_isolation"); err != nil {
				return err
			}

			if err := tx.GetContext(ctx, &readOnly, "SHOW transaction_read_only"); err != nil {
				return err
			}

			assert.Equal(t, "repeatable read", level)
			assert.Equal(t, "on", readOnly)

			var name string
			if err := tx.GetContext(ctx, &name, "SELECT name FROM "+table+" WHERE id = $1", "a"); err != nil {
				return err
			}

			assert.Equal(t, "n-a", name)

			return pgInsert(table, "b")(ctx, tx)
		})

		var pqErr *pq.Error
		require.ErrorAs(t, err, &pqErr)
		assert.Equal(t, pqerror.ReadOnlySQLTransaction, pqErr.Code)
		assert.Equal(t, 1, pgCount(t, p, table))
	})

	t.Run("get with no match is ErrNoRows", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		err := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			var name string

			return tx.GetContext(ctx, &name, "SELECT name FROM "+table+" WHERE id = $1", "missing")
		})

		require.ErrorIs(t, err, storage.ErrNoRows)
		require.ErrorIs(t, err, sql.ErrNoRows)

		syntaxErr := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			var name string

			return tx.GetContext(ctx, &name, "SELEC name FROM "+table)
		})

		require.Error(t, syntaxErr)
		assert.NotErrorIs(t, syntaxErr, storage.ErrNoRows)
	})

	t.Run("two unique keys are told apart by constraint name", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		_, err := p.Client.ExecContext(t.Context(), fmt.Sprintf(`
			ALTER TABLE %[1]s ADD COLUMN email TEXT, ADD COLUMN handle TEXT;
			ALTER TABLE %[1]s ADD CONSTRAINT %[1]s_email_key UNIQUE (email);
			ALTER TABLE %[1]s ADD CONSTRAINT %[1]s_handle_key UNIQUE (handle)`, table))
		require.NoError(t, err)

		insert := func(id, email, handle string) error {
			return p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
				_, err := tx.ExecContext(ctx,
					"INSERT INTO "+table+" (id, name, email, handle) VALUES ($1, $2, $3, $4)", id, "n", email, handle)

				return err
			})
		}

		require.NoError(t, insert("1", "e1", "h1"))

		var ce *storage.ConstraintError

		require.ErrorAs(t, insert("2", "e1", "h2"), &ce)
		assert.Equal(t, table+"_email_key", ce.Constraint)

		require.ErrorAs(t, insert("3", "e3", "h1"), &ce)
		assert.Equal(t, table+"_handle_key", ce.Constraint)
	})

	t.Run("deadlock is typed and keeps 40P01", func(t *testing.T) {
		p, table := newPostgresTxIntegration(t)

		require.NoError(t, p.WithTx(t.Context(), nil, pgInsert(table, "a", "b")))

		update := func(ctx context.Context, tx storage.Tx, id string) error {
			_, err := tx.ExecContext(ctx, "UPDATE "+table+" SET name = name || '+' WHERE id = $1", id)

			return err
		}

		var (
			aLocked, bLocked = make(chan struct{}), make(chan struct{})
			wg               sync.WaitGroup
			aErr             error
		)

		// A locks a then wants b; B locks b then wants a.
		wg.Go(func() {
			aErr = p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
				err := update(ctx, tx, "a")
				close(aLocked)

				if err != nil {
					return err
				}

				<-bLocked

				return update(ctx, tx, "b")
			})
		})

		bErr := p.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			<-aLocked

			err := update(ctx, tx, "b")
			close(bLocked)

			if err != nil {
				return err
			}

			return update(ctx, tx, "a")
		})

		wg.Wait()

		errs := []error{aErr, bErr}
		deadlocks := 0

		for _, err := range errs {
			if err == nil {
				continue
			}

			require.ErrorIs(t, err, storage.ErrDeadlock)

			var pqErr *pq.Error
			require.ErrorAs(t, err, &pqErr)
			assert.Equal(t, pqerror.TRDeadlockDetected, pqErr.Code)

			deadlocks++
		}

		assert.Equal(t, 1, deadlocks, "exactly one side is the deadlock victim")
	})
}
