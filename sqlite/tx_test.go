//go:build cgo

package sqlite

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/dal/sqlcommon/v4/sqltx"
	"github.com/thalesfsp/dal/v4/storage"
)

// txDSNQuery is the DSN query every transaction test relies on: the busy
// timeout lets writers queue, WAL lets readers run beside a writer, and
// foreign keys are off in SQLite unless asked for.
const txDSNQuery = "_busy_timeout=5000&_journal_mode=WAL&_foreign_keys=on&_synchronous=FULL"

const txSchema = `
CREATE TABLE IF NOT EXISTS items (
	id   TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	qty  INTEGER NOT NULL DEFAULT 0 CHECK (qty >= 0)
);
CREATE TABLE IF NOT EXISTS parents (id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS children (
	id        TEXT PRIMARY KEY,
	parent_id TEXT REFERENCES parents(id)
);
CREATE TABLE IF NOT EXISTS deferred_children (
	id        TEXT PRIMARY KEY,
	parent_id TEXT REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED
);`

const insertItem = "INSERT INTO items (id, name, qty) VALUES (?, ?, ?)"

var errTxTest = errors.New("tx test: fn failed")

type txItem struct {
	ID   string `db:"id"`
	Name string `db:"name"`
	Qty  int    `db:"qty"`
}

// txDSN returns a file DSN in a fresh temp dir with the given query.
func txDSN(t *testing.T, query string) string {
	t.Helper()

	dsn := "file:" + filepath.Join(t.TempDir(), "tx.db")
	if query != "" {
		dsn += "?" + query
	}

	return dsn
}

// openTxStore opens dsn and creates the test schema.
func openTxStore(t *testing.T, dsn string) *SQLite {
	t.Helper()

	s, err := New(t.Context(), dsn)
	require.NoError(t, err)

	t.Cleanup(func() { _ = s.Close() })

	_, err = s.Client.ExecContext(t.Context(), txSchema)
	require.NoError(t, err)

	return s
}

func newTxStore(t *testing.T) *SQLite {
	t.Helper()

	return openTxStore(t, txDSN(t, txDSNQuery))
}

func countRows(t *testing.T, s *SQLite, table string) int {
	t.Helper()

	var n int
	require.NoError(t, s.Client.GetContext(t.Context(), &n, "SELECT COUNT(*) FROM "+table))

	return n
}

func insertFn(ids ...string) func(context.Context, storage.Tx) error {
	return func(ctx context.Context, tx storage.Tx) error {
		for _, id := range ids {
			if _, err := tx.ExecContext(ctx, insertItem, id, "name-"+id, 1); err != nil {
				return err
			}
		}

		return nil
	}
}

func TestSQLiteWithTx_CommitsBothInserts(t *testing.T) {
	s := newTxStore(t)

	require.NoError(t, s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		if err := insertFn("a", "b")(ctx, tx); err != nil {
			return err
		}

		// Reads inside the unit see its own writes.
		var got []txItem
		if err := tx.SelectContext(ctx, &got, "SELECT id, name, qty FROM items ORDER BY id"); err != nil {
			return err
		}

		assert.Len(t, got, 2)

		var one txItem
		if err := tx.GetContext(ctx, &one, "SELECT id, name, qty FROM items WHERE id = ?", "b"); err != nil {
			return err
		}

		assert.Equal(t, txItem{ID: "b", Name: "name-b", Qty: 1}, one)
		assert.Equal(t, "SELECT ?", tx.Rebind("SELECT ?"), "sqlite keeps ? placeholders")

		return nil
	}))

	assert.Equal(t, 2, countRows(t, s, "items"))
}

// Negative control: two writes, then an error, must leave nothing behind.
func TestSQLiteWithTx_RollbackOnErrorLeavesZeroRows(t *testing.T) {
	s := newTxStore(t)

	err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		if err := insertFn("a", "b")(ctx, tx); err != nil {
			return err
		}

		return fmt.Errorf("wrapped: %w", errTxTest)
	})

	require.ErrorIs(t, err, errTxTest)
	assert.Equal(t, 0, countRows(t, s, "items"))
}

// Self-attack 1: fn's own wrapped ErrUniqueViolation (not from the driver)
// still rolls back and comes back intact.
func TestSQLiteWithTx_FnOwnTypedErrorRollsBackIntact(t *testing.T) {
	s := newTxStore(t)
	own := fmt.Errorf("attempt already open: %w", storage.ErrUniqueViolation)

	err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		if err := insertFn("a")(ctx, tx); err != nil {
			return err
		}

		return own
	})

	assert.Same(t, own, err)
	require.ErrorIs(t, err, storage.ErrUniqueViolation)
	assert.Equal(t, 0, countRows(t, s, "items"))
}

// Negative control: a panic must roll back and re-panic with the same value.
func TestSQLiteWithTx_RollbackOnPanicLeavesZeroRows(t *testing.T) {
	s := newTxStore(t)
	s.Client.SetMaxOpenConns(1) // the next query must reuse the panicked conn

	want := errors.New("panic value")

	func() {
		defer func() {
			assert.Equal(t, want, recover())
		}()

		_ = s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			if err := insertFn("a")(ctx, tx); err != nil {
				return err
			}

			panic(want)
		})

		t.Fatal("WithTx must re-panic")
	}()

	assert.Equal(t, 0, countRows(t, s, "items"))
	require.NoError(t, s.WithTx(t.Context(), nil, insertFn("b")), "connection usable after a panic")
}

func TestSQLiteWithTx_TypedConstraintErrors(t *testing.T) {
	tests := []struct {
		name       string
		kind       error
		constraint string // what SQLite names in its message; FK names nothing
		fn         func(ctx context.Context, tx storage.Tx) error
	}{
		{
			name:       "duplicate primary key",
			kind:       storage.ErrUniqueViolation,
			constraint: "items.id",
			fn:         insertFn("dup", "dup"),
		},
		{
			name: "foreign key",
			kind: storage.ErrForeignKeyViolation,
			fn: func(ctx context.Context, tx storage.Tx) error {
				_, err := tx.ExecContext(ctx, "INSERT INTO children (id, parent_id) VALUES (?, ?)", "c", "missing")

				return err
			},
		},
		{
			name:       "check",
			kind:       storage.ErrCheckViolation,
			constraint: "qty >= 0",
			fn: func(ctx context.Context, tx storage.Tx) error {
				_, err := tx.ExecContext(ctx, insertItem, "neg", "n", -1)

				return err
			},
		},
		{
			name:       "not null",
			kind:       storage.ErrNotNullViolation,
			constraint: "items.name",
			fn: func(ctx context.Context, tx storage.Tx) error {
				_, err := tx.ExecContext(ctx, insertItem, "nul", nil, 1)

				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTxStore(t)

			var seen error

			err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
				seen = tt.fn(ctx, tx)

				return seen
			})

			// fn itself sees the typed error, not only the caller.
			require.ErrorIs(t, seen, tt.kind)
			require.ErrorIs(t, err, tt.kind)

			var ce *storage.ConstraintError
			require.ErrorAs(t, err, &ce)
			assert.Equal(t, tt.kind, ce.Kind)
			assert.Equal(t, tt.constraint, ce.Constraint)

			var se sqlite3.Error
			require.ErrorAs(t, err, &se, "driver error stays reachable")
			assert.Equal(t, sqlite3.ErrConstraint, se.Code)

			assert.Equal(t, 0, countRows(t, s, "items")+countRows(t, s, "children"))
		})
	}
}

// The DSN reaches the driver unchanged: the FK violation above fires only
// because the DSN says `_foreign_keys=on`.
func TestSQLiteWithTx_DSNOptionsPassThrough(t *testing.T) {
	s := openTxStore(t, txDSN(t, "_busy_timeout=5000"))

	require.NoError(t, s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO children (id, parent_id) VALUES (?, ?)", "c", "missing")

		return err
	}), "without _foreign_keys=on SQLite does not enforce the FK")

	s = newTxStore(t)

	var mode string
	require.NoError(t, s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		return tx.GetContext(ctx, &mode, "PRAGMA journal_mode")
	}))
	assert.Equal(t, "wal", mode)
}

func TestSQLiteWithTx_UnknownErrorPassesThroughUnchanged(t *testing.T) {
	s := newTxStore(t)

	err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO no_such_table (id) VALUES (?)", "x")

		return err
	})

	require.Error(t, err)

	var ce *storage.ConstraintError
	assert.NotErrorAs(t, err, &ce)

	var se sqlite3.Error
	require.ErrorAs(t, err, &se)
	assert.Equal(t, sqlite3.ErrError, se.Code)
}

// 16 goroutines race the same primary key: exactly one commits and the other
// 15 get the typed unique violation, never SQLITE_BUSY.
func TestSQLiteWithTx_ConcurrentSameKey16Goroutines(t *testing.T) {
	s := newTxStore(t)

	const workers = 16

	var (
		start   = make(chan struct{})
		wg      sync.WaitGroup
		results = make([]error, workers)
	)

	for i := range workers {
		wg.Go(func() {
			<-start

			results[i] = s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
				// Read-then-write: the conditional-insert shape that fails to
				// upgrade its lock under a deferred BEGIN.
				var n int
				if err := tx.GetContext(ctx, &n, "SELECT COUNT(*) FROM items WHERE id = ?", "same"); err != nil {
					return err
				}

				_, err := tx.ExecContext(ctx, insertItem, "same", fmt.Sprintf("g%d", i), 1)

				return err
			})
		})
	}

	close(start)
	wg.Wait()

	committed, unique := 0, 0

	for _, err := range results {
		switch {
		case err == nil:
			committed++
		case errors.Is(err, storage.ErrUniqueViolation):
			unique++
		default:
			t.Errorf("unexpected error (want unique violation): %v", err)
		}
	}

	assert.Equal(t, 1, committed)
	assert.Equal(t, workers-1, unique)
	assert.Equal(t, 1, countRows(t, s, "items"))
}

const (
	helperEnv = "DAL_SQLITE_TX_HELPER"
	helperDSN = "DAL_SQLITE_TX_DSN"
)

// TestSQLiteTxHelperProcess is not a test: it is the child process of
// TestSQLiteWithTx_TwoProcessesSameKey and does nothing unless that test
// re-executed the binary with helperEnv set. It prints READY once the
// database is open, waits for a line on stdin, races the insert, and prints
// RESULT=<outcome>.
func TestSQLiteTxHelperProcess(t *testing.T) {
	if os.Getenv(helperEnv) != "1" {
		return
	}

	s, err := New(t.Context(), os.Getenv(helperDSN))
	if err != nil {
		fmt.Printf("RESULT=other:%v\n", err) //nolint:forbidigo // reported to the parent process

		return
	}

	defer func() { _ = s.Close() }()

	fmt.Println("READY") //nolint:forbidigo // handshake with the parent process

	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		fmt.Printf("RESULT=other:%v\n", err) //nolint:forbidigo // reported to the parent process

		return
	}

	fmt.Println("RESULT=" + classify(s.WithTx(t.Context(), nil, insertFn("same")))) //nolint:forbidigo // reported to the parent process
}

func classify(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, storage.ErrUniqueViolation):
		return "unique"
	default:
		return "other:" + err.Error()
	}
}

// helperChild is one re-executed test binary and its output lines.
type helperChild struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	lines  chan string
	stderr *bytes.Buffer
}

// next returns the remainder of the first output line with prefix, or false
// if the child exits or ctx ends first.
func (c *helperChild) next(ctx context.Context, prefix string) (string, bool) {
	for {
		select {
		case line, open := <-c.lines:
			if !open {
				return "", false
			}

			if after, found := strings.CutPrefix(line, prefix); found {
				return after, true
			}
		case <-ctx.Done():
			return "", false
		}
	}
}

// Two child processes plus this one race the same insert on one file.
func TestSQLiteWithTx_TwoProcessesSameKey(t *testing.T) {
	dsn := txDSN(t, txDSNQuery)
	s := openTxStore(t, dsn)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	const children = 2

	kids := make([]*helperChild, children)

	for i := range children {
		// Re-execute this test binary as another writer process.
		cmd := exec.CommandContext(ctx, os.Args[0], //nolint:gosec // os.Args[0] is this test binary, not external input.
			"-test.run=^TestSQLiteTxHelperProcess$", "-test.count=1")
		cmd.Env = append(os.Environ(), helperEnv+"=1", helperDSN+"="+dsn)

		stdin, err := cmd.StdinPipe()
		require.NoError(t, err)

		stdout, err := cmd.StdoutPipe()
		require.NoError(t, err)

		kid := &helperChild{cmd: cmd, stdin: stdin, lines: make(chan string, 64), stderr: &bytes.Buffer{}}
		cmd.Stderr = kid.stderr
		require.NoError(t, cmd.Start())

		go func() {
			defer close(kid.lines)

			sc := bufio.NewScanner(stdout)
			for sc.Scan() {
				kid.lines <- sc.Text()
			}
		}()

		kids[i] = kid
	}

	// Wait until every child has opened the database, then release them all.
	for i, kid := range kids {
		_, ready := kid.next(ctx, "READY")
		require.True(t, ready, "child %d never became ready: %s", i, kid.stderr)
	}

	for _, kid := range kids {
		_, err := io.WriteString(kid.stdin, "go\n")
		require.NoError(t, err)
	}

	results := make([]string, 0, 1+children)
	results = append(results, classify(s.WithTx(ctx, nil, insertFn("same"))))

	for i, kid := range kids {
		result, reported := kid.next(ctx, "RESULT=")
		require.True(t, reported, "child %d reported nothing: %s", i, kid.stderr)

		for range kid.lines {
			// Drain stdout: Wait must not run before every read completes.
		}

		require.NoError(t, kid.cmd.Wait(), "child %d: %s", i, kid.stderr)

		results = append(results, result)
	}

	ok, unique := 0, 0

	for _, r := range results {
		switch r {
		case "ok":
			ok++
		case "unique":
			unique++
		default:
			t.Errorf("unexpected outcome: %s", r)
		}
	}

	assert.Equal(t, 1, ok, "results: %v", results)
	assert.Equal(t, children, unique, "results: %v", results)
	assert.Equal(t, 1, countRows(t, s, "items"))
}

func TestSQLiteWithTx_DeferredForeignKeyFailsAtCommit(t *testing.T) {
	s := newTxStore(t)
	s.Client.SetMaxOpenConns(1)

	var insideErr error

	err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		_, insideErr = tx.ExecContext(ctx, "INSERT INTO deferred_children (id, parent_id) VALUES (?, ?)", "c", "missing")

		return insideErr
	})

	require.NoError(t, insideErr, "a deferred FK is only checked at COMMIT")
	require.ErrorIs(t, err, storage.ErrForeignKeyViolation)

	var ce *storage.ConstraintError
	require.ErrorAs(t, err, &ce)
	assert.Equal(t, 0, countRows(t, s, "deferred_children"))

	// The failed COMMIT left no open transaction on the pooled connection.
	require.NoError(t, s.WithTx(t.Context(), nil, insertFn("after")))
	assert.Equal(t, 1, countRows(t, s, "items"))
}

func TestSQLiteWithTx_ReadOnly(t *testing.T) {
	s := newTxStore(t)
	s.Client.SetMaxOpenConns(1) // every step below reuses the same connection

	require.NoError(t, s.WithTx(t.Context(), nil, insertFn("seed")))

	ro := &storage.TxOptions{ReadOnly: true}

	// Reads work.
	var n int
	require.NoError(t, s.WithTx(t.Context(), ro, func(ctx context.Context, tx storage.Tx) error {
		return tx.GetContext(ctx, &n, "SELECT COUNT(*) FROM items")
	}))
	assert.Equal(t, 1, n)

	// A write fails, even when fn swallows the error and asks to commit.
	var writeErr error

	require.NoError(t, s.WithTx(t.Context(), ro, func(ctx context.Context, tx storage.Tx) error {
		_, writeErr = tx.ExecContext(ctx, insertItem, "ro", "ro", 1)

		return nil
	}))

	var se sqlite3.Error
	require.ErrorAs(t, writeErr, &se)
	assert.Equal(t, sqlite3.ErrReadonly, se.Code)
	assert.Equal(t, 1, countRows(t, s, "items"))

	// And when fn returns the error, it rolls back.
	err := s.WithTx(t.Context(), ro, insertFn("ro2"))
	require.ErrorAs(t, err, &se)
	assert.Equal(t, 1, countRows(t, s, "items"))

	// The pooled connection is writable again: query_only was reset.
	_, err = s.Client.ExecContext(t.Context(), insertItem, "after", "after", 1)
	require.NoError(t, err)

	var queryOnly int
	require.NoError(t, s.Client.GetContext(t.Context(), &queryOnly, "PRAGMA query_only"))
	assert.Equal(t, 0, queryOnly)
}

// A transaction ended behind WithTx's back (here a ROLLBACK smuggled in a
// multi-statement string, which the keyword check does not inspect) is
// reported, and WithTx does not try to roll back what is already over: the
// connection is clean and stays pooled.
func TestSQLiteWithTx_EndedBehindTheBackLeavesACleanConn(t *testing.T) {
	s := newTxStore(t)
	s.Client.SetMaxOpenConns(1)

	require.Equal(t, 1, s.Client.Stats().OpenConnections)

	err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		if err := insertFn("a")(ctx, tx); err != nil {
			return err
		}

		if _, err := tx.ExecContext(ctx, "SELECT 1; ROLLBACK"); err != nil {
			return err
		}

		return errTxTest
	})

	require.ErrorIs(t, err, errTxTest)
	require.ErrorIs(t, err, storage.ErrTxAborted)
	assert.NotContains(t, err.Error(), "no transaction is active", "WithTx must not roll back twice")
	assert.Equal(t, 1, s.Client.Stats().OpenConnections, "a clean connection stays pooled")
	assert.Equal(t, 0, countRows(t, s, "items"))

	require.NoError(t, s.WithTx(t.Context(), nil, insertFn("b")))
	assert.Equal(t, 1, countRows(t, s, "items"))
}

func TestSQLiteWithTx_DDLAndUserVersion(t *testing.T) {
	migrate := func(ctx context.Context, tx storage.Tx) error {
		if _, err := tx.ExecContext(ctx, "CREATE TABLE schema_version (version INTEGER NOT NULL)"); err != nil {
			return err
		}

		if _, err := tx.ExecContext(ctx, "INSERT INTO schema_version (version) VALUES (?)", 1); err != nil {
			return err
		}

		if _, err := tx.ExecContext(ctx, "PRAGMA user_version = 7"); err != nil {
			return err
		}

		var v int
		if err := tx.GetContext(ctx, &v, "PRAGMA user_version"); err != nil {
			return err
		}

		if v != 7 {
			return fmt.Errorf("user_version inside tx = %d", v)
		}

		return nil
	}

	tableCount := func(t *testing.T, s *SQLite) int {
		t.Helper()

		var n int
		require.NoError(t, s.Client.GetContext(t.Context(), &n,
			"SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'"))

		return n
	}

	userVersion := func(t *testing.T, s *SQLite) int {
		t.Helper()

		var v int
		require.NoError(t, s.Client.GetContext(t.Context(), &v, "PRAGMA user_version"))

		return v
	}

	t.Run("committed", func(t *testing.T) {
		s := newTxStore(t)
		require.NoError(t, s.WithTx(t.Context(), nil, migrate))
		assert.Equal(t, 1, tableCount(t, s))
		assert.Equal(t, 7, userVersion(t, s))
		assert.Equal(t, 1, countRows(t, s, "schema_version"))
	})

	t.Run("rolled back", func(t *testing.T) {
		s := newTxStore(t)
		err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			if err := migrate(ctx, tx); err != nil {
				return err
			}

			return errTxTest
		})
		require.ErrorIs(t, err, errTxTest)
		assert.Equal(t, 0, tableCount(t, s))
		assert.Equal(t, 0, userVersion(t, s))
	})
}

func TestTxLockMode(t *testing.T) {
	tests := []struct {
		dsn  string
		want string
	}{
		{"test.db", "immediate"},
		{"/var/data/test.db?_busy_timeout=5000&_foreign_keys=on", "immediate"},
		{"file:test.db?cache=shared&mode=rwc", "immediate"},
		{":memory:", "immediate"},
		{"file::memory:?cache=shared", "immediate"},
		{"file:test.db?_txlock=deferred", "deferred"},
		{"test.db?_busy_timeout=1&_txlock=DEFERRED", "deferred"},
		{"test.db?_txlock=exclusive", "exclusive"},
		{"test.db?_txlock=immediate", "immediate"},
		{"test.db?_txlock=bogus", "immediate"},
		{"test.db?%zz", "immediate"},
		{"?_txlock=deferred", "immediate"}, // go-sqlite3 ignores a query at position 0
	}

	for _, tt := range tests {
		t.Run(tt.dsn, func(t *testing.T) {
			assert.Equal(t, tt.want, txLockMode(tt.dsn))
		})
	}
}

func TestBeginStatement(t *testing.T) {
	got, err := beginStatement("x.db", &storage.TxOptions{})
	require.NoError(t, err)
	assert.Equal(t, "BEGIN IMMEDIATE", got)

	got, err = beginStatement("x.db?_txlock=deferred", &storage.TxOptions{Isolation: sql.LevelSerializable})
	require.NoError(t, err)
	assert.Equal(t, "BEGIN DEFERRED", got)

	got, err = beginStatement("x.db?_txlock=exclusive", &storage.TxOptions{ReadOnly: true})
	require.NoError(t, err)
	assert.Equal(t, "BEGIN DEFERRED", got, "read-only never takes the write lock")

	got, err = beginStatement("x.db", &storage.TxOptions{Isolation: sql.LevelRepeatableRead})
	require.NoError(t, err, "serializable satisfies repeatable read")
	assert.Equal(t, "BEGIN IMMEDIATE", got)

	got, err = beginStatement("x.db", &storage.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	require.NoError(t, err)
	assert.Equal(t, "BEGIN DEFERRED", got)

	_, err = beginStatement("x.db", &storage.TxOptions{Isolation: sql.LevelReadCommitted})
	require.ErrorIs(t, err, errUnsupportedIsolation)
}

// With the default lock a second writer's BEGIN needs the write lock the
// first writer holds, so with no busy timeout it fails busy at once;
// `_txlock=deferred` in the DSN opts out, and its BEGIN takes no lock and
// succeeds. The first writer provably holds its transaction (it has written
// and waits on a channel) for the whole time the contender runs.
func TestSQLiteWithTx_TxLockModeHonoured(t *testing.T) {
	const noWait = "_busy_timeout=0&_journal_mode=WAL&_foreign_keys=on"

	tests := []struct {
		name     string
		query    string
		wantBusy bool
	}{
		{name: "default is immediate", query: noWait, wantBusy: true},
		{name: "_txlock=deferred opts out", query: noWait + "&_txlock=deferred", wantBusy: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := openTxStore(t, txDSN(t, tt.query))

			var (
				holding  = make(chan struct{})
				release  = make(chan struct{})
				wg       sync.WaitGroup
				firstErr error
			)

			wg.Go(func() {
				firstErr = s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
					if err := insertFn("first")(ctx, tx); err != nil {
						close(holding)

						return err
					}

					close(holding)
					<-release

					return nil
				})
			})

			<-holding

			contenderRan := false
			contenderErr := s.WithTx(t.Context(), nil, func(context.Context, storage.Tx) error {
				contenderRan = true

				return nil
			})

			close(release)
			wg.Wait()
			require.NoError(t, firstErr)

			if tt.wantBusy {
				var se sqlite3.Error
				require.ErrorAs(t, contenderErr, &se)
				assert.Equal(t, sqlite3.ErrBusy, se.Code)
				assert.False(t, contenderRan)
			} else {
				require.NoError(t, contenderErr)
				assert.True(t, contenderRan)
			}

			assert.Equal(t, 1, countRows(t, s, "items"))
		})
	}
}

func TestSQLiteWithTx_InvalidInput(t *testing.T) {
	s := newTxStore(t)

	require.ErrorIs(t, s.WithTx(t.Context(), nil, nil), sqltx.ErrNilFunc)

	called := false
	err := s.WithTx(t.Context(), &storage.TxOptions{Isolation: sql.LevelReadCommitted},
		func(context.Context, storage.Tx) error {
			called = true

			return nil
		})
	require.ErrorIs(t, err, errUnsupportedIsolation)
	assert.False(t, called)

	require.NoError(t, s.WithTx(t.Context(), &storage.TxOptions{Isolation: sql.LevelSerializable}, insertFn("ser")))
	assert.Equal(t, 1, countRows(t, s, "items"))
}

func TestSQLiteWithTx_BeginFailsOnClosedClient(t *testing.T) {
	s := newTxStore(t)
	require.NoError(t, s.Close())

	for _, opts := range []*storage.TxOptions{nil, {ReadOnly: true}} {
		err := s.WithTx(t.Context(), opts, insertFn("a"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "begin transaction")
	}
}

// BEGIN itself fails when a statement on the same connection is mid-flight
// is not reachable from outside; a cancelled context is.
func TestSQLiteWithTx_BeginFailsOnCancelledContext(t *testing.T) {
	s := newTxStore(t)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	called := false
	err := s.WithTx(ctx, nil, func(context.Context, storage.Tx) error {
		called = true

		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, called)
}

// Self-attack 3: cancelling the context mid-fn leaves no row.
func TestSQLiteWithTx_ContextCancelledMidFn(t *testing.T) {
	for _, returnErr := range []bool{true, false} {
		t.Run(fmt.Sprintf("fn returns error=%v", returnErr), func(t *testing.T) {
			s := newTxStore(t)
			s.Client.SetMaxOpenConns(1)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			err := s.WithTx(ctx, nil, func(ctx context.Context, tx storage.Tx) error {
				if err := insertFn("a")(ctx, tx); err != nil {
					return err
				}

				cancel()

				_, err := tx.ExecContext(ctx, insertItem, "b", "b", 1)
				if returnErr {
					return err
				}

				return nil // swallow it: COMMIT must still refuse
			})

			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, 0, countRows(t, s, "items"))
			require.NoError(t, s.WithTx(t.Context(), nil, insertFn("after")), "connection usable afterwards")
		})
	}
}

// Self-attack 2: writing through the adapter (not tx) inside fn uses a second
// connection, which cannot get the write lock. It fails after the busy
// timeout; it does not hang.
func TestSQLiteWithTx_AdapterWriteInsideFnFails(t *testing.T) {
	t.Run("pool has a free connection: busy timeout", func(t *testing.T) {
		s := openTxStore(t, txDSN(t, "_busy_timeout=200&_journal_mode=WAL"))

		var createErr error

		start := time.Now()

		require.NoError(t, s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			_, createErr = s.Create(ctx, "via-adapter", "items", txItem{ID: "via-adapter", Name: "x", Qty: 1}, nil)

			return insertFn("via-tx")(ctx, tx)
		}))

		require.Error(t, createErr)
		assert.Contains(t, createErr.Error(), "database is locked")
		assert.Less(t, time.Since(start), 5*time.Second)
		assert.Equal(t, 1, countRows(t, s, "items"))
	})

	t.Run("one-connection pool: waits until ctx is done", func(t *testing.T) {
		s := newTxStore(t)
		s.Client.SetMaxOpenConns(1)

		var createErr error

		err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			cctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()

			_, createErr = s.Create(cctx, "via-adapter", "items", txItem{ID: "via-adapter", Name: "x", Qty: 1}, nil)

			return createErr
		})

		require.ErrorIs(t, createErr, context.DeadlineExceeded)
		require.Error(t, err)
		assert.Equal(t, 0, countRows(t, s, "items"))
	})
}

// A connection that is already inside a transaction makes BEGIN fail; the
// read-only flag set before it must still be reset.
func TestSQLiteWithTx_BeginFailsResetsQueryOnly(t *testing.T) {
	s := newTxStore(t)
	s.Client.SetMaxOpenConns(1)

	// Leave the only pooled connection inside an open transaction.
	_, err := s.Client.ExecContext(t.Context(), "BEGIN")
	require.NoError(t, err)

	err = s.WithTx(t.Context(), &storage.TxOptions{ReadOnly: true}, func(context.Context, storage.Tx) error {
		t.Fatal("fn must not run when BEGIN fails")

		return nil
	})
	require.ErrorContains(t, err, "cannot start a transaction within a transaction")

	var queryOnly int
	require.NoError(t, s.Client.GetContext(t.Context(), &queryOnly, "PRAGMA query_only"))
	assert.Equal(t, 0, queryOnly)

	// The connection that was inside a transaction was discarded: the one in
	// the pool now has nothing to roll back.
	_, err = s.Client.ExecContext(t.Context(), "ROLLBACK")
	require.ErrorContains(t, err, "no transaction is active")
}

func TestMapError_NonSQLiteErrorPassesThrough(t *testing.T) {
	assert.Same(t, errTxTest, mapError(errTxTest))
}

// GateBraid maps different unique keys to different errors: the constraint
// name must tell two unique indexes apart.
func TestSQLiteWithTx_ConstraintNameTellsUniqueKeysApart(t *testing.T) {
	s := newTxStore(t)

	_, err := s.Client.ExecContext(t.Context(), `
		CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT NOT NULL, handle TEXT NOT NULL);
		CREATE UNIQUE INDEX users_email ON users (email);
		CREATE UNIQUE INDEX users_handle ON users (handle);`)
	require.NoError(t, err)

	insert := func(id, email, handle string) error {
		return s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			_, err := tx.ExecContext(ctx, "INSERT INTO users (id, email, handle) VALUES (?, ?, ?)", id, email, handle)

			return err
		})
	}

	require.NoError(t, insert("1", "e1", "h1"))

	constraintOf := func(err error) string {
		t.Helper()
		require.ErrorIs(t, err, storage.ErrUniqueViolation)

		var ce *storage.ConstraintError
		require.ErrorAs(t, err, &ce)

		return ce.Constraint
	}

	assert.Equal(t, "users.email", constraintOf(insert("2", "e1", "h2")))
	assert.Equal(t, "users.handle", constraintOf(insert("3", "e3", "h1")))
	assert.Equal(t, "users.id", constraintOf(insert("1", "e4", "h4")))
	assert.Equal(t, 1, countRows(t, s, "users"))
}

func TestConstraintName(t *testing.T) {
	tests := map[string]string{
		"UNIQUE constraint failed: t.a":      "t.a",
		"UNIQUE constraint failed: t.a, t.b": "t.a, t.b",
		"CHECK constraint failed: positive":  "positive",
		"FOREIGN KEY constraint failed":      "",
		"database is locked":                 "",
	}

	for msg, want := range tests {
		assert.Equal(t, want, constraintName(msg), msg)
	}
}

// SQLite transactions are serializable, which satisfies a read-only
// REPEATABLE READ request: reads work and writes fail.
func TestSQLiteWithTx_ReadOnlyRepeatableRead(t *testing.T) {
	s := newTxStore(t)
	require.NoError(t, s.WithTx(t.Context(), nil, insertFn("seed")))

	opts := &storage.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead}

	var name string
	require.NoError(t, s.WithTx(t.Context(), opts, func(ctx context.Context, tx storage.Tx) error {
		return tx.GetContext(ctx, &name, "SELECT name FROM items WHERE id = ?", "seed")
	}))
	assert.Equal(t, "name-seed", name)

	err := s.WithTx(t.Context(), opts, insertFn("ro"))

	var se sqlite3.Error
	require.ErrorAs(t, err, &se)
	assert.Equal(t, sqlite3.ErrReadonly, se.Code)
	assert.Equal(t, 1, countRows(t, s, "items"))
}

func TestSQLiteWithTx_GetContextNoRows(t *testing.T) {
	s := newTxStore(t)

	var item txItem

	err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
		return tx.GetContext(ctx, &item, "SELECT * FROM items WHERE id = ?", "missing")
	})
	require.ErrorIs(t, err, storage.ErrNoRows)
	require.ErrorIs(t, err, sql.ErrNoRows)

	t.Run("a syntax error is not ErrNoRows", func(t *testing.T) {
		err := s.WithTx(t.Context(), nil, func(ctx context.Context, tx storage.Tx) error {
			return tx.GetContext(ctx, &item, "SELEC * FROM items")
		})
		require.Error(t, err)
		assert.NotErrorIs(t, err, storage.ErrNoRows)
		assert.NotErrorIs(t, err, sql.ErrNoRows)
	})

	t.Run("a cancelled context is not ErrNoRows", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())

		var getErr error

		err := s.WithTx(ctx, nil, func(ctx context.Context, tx storage.Tx) error {
			cancel()

			getErr = tx.GetContext(ctx, &item, "SELECT * FROM items WHERE id = ?", "missing")

			return getErr
		})
		require.ErrorIs(t, getErr, context.Canceled)
		assert.NotErrorIs(t, getErr, storage.ErrNoRows)
		require.ErrorIs(t, err, context.Canceled)
	})
}
