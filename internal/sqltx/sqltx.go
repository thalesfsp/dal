// Package sqltx holds the transaction plumbing shared by the SQL adapters: the
// storage.Tx wrapper and the commit / rollback / panic control flow.
package sqltx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thalesfsp/dal/v3/storage"
)

// ErrNilFunc is returned when WithTx is called with a nil function.
var ErrNilFunc = errors.New("transaction function is nil")

// Querier is the subset of *sqlx.Tx and *sqlx.Conn the wrapper needs.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	GetContext(ctx context.Context, dest any, query string, args ...any) error
	SelectContext(ctx context.Context, dest any, query string, args ...any) error
	Rebind(query string) string
}

// MapFunc turns a driver error into a *storage.ConstraintError when it is a
// constraint violation, wraps it with storage.ErrDeadlock or
// storage.ErrSerializationFailure when it is one of those, and returns it
// unchanged otherwise.
type MapFunc func(err error) error

// Option configures NewTx.
type Option func(*tx)

// WithInTx makes the Tx ask inTx, after every statement, whether the
// connection is still inside the transaction. Once it is not (the database
// ended the transaction, e.g. a SQLite `INSERT OR ROLLBACK` conflict), the Tx
// is dead: every later call returns storage.ErrTxAborted without sending
// anything, and Run never commits.
func WithInTx(inTx func() bool) Option {
	return func(t *tx) { t.inTx = inTx }
}

// WithNestedComments makes the keyword check read `/* */` comments as
// nesting, as postgres does: `/* a /* b */ c */` is one comment. Leave it off
// for SQLite, which ends a block comment at the first `*/`.
func WithNestedComments() Option {
	return func(t *tx) { t.nested = true }
}

// WithoutControlCheck turns the keyword check off, so every statement is sent
// as is. Only tests use it, to prove the adapter's other boundary layers hold
// on their own.
func WithoutControlCheck() Option {
	return func(t *tx) { t.noControlCheck = true }
}

// tx implements storage.Tx. The handle is an unexported field, never embedded,
// so the caller's function cannot type-assert Commit or Rollback out of it.
type tx struct {
	q      Querier
	mapErr MapFunc
	inTx   func() bool

	nested         bool // block comments nest (postgres)
	noControlCheck bool // tests only: send transaction control as is

	// mu serialises each statement with its inTx check, so a statement from
	// another goroutine in fn can never run between a statement that ended
	// the transaction and the dead flag being set (it would autocommit).
	mu   sync.Mutex
	dead atomic.Bool
}

// do runs one statement: it refuses a done context, a transaction control
// statement, and a dead Tx before sending anything, and marks the Tx dead
// when the statement left the connection outside the transaction.
func (t *tx) do(ctx context.Context, query string, stmt func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if !t.noControlCheck {
		if kw := txControlKeyword(query, t.nested); kw != "" {
			return fmt.Errorf("%w: %s", storage.ErrTxControlStatement, kw)
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.dead.Load() {
		return storage.ErrTxAborted
	}

	err := stmt()

	if t.inTx != nil && !t.inTx() {
		t.dead.Store(true)
	}

	return err
}

// aborted reports whether the database ended the transaction.
func (t *tx) aborted() bool {
	return t.dead.Load()
}

// ExecContext implements storage.Tx.
func (t *tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	var res sql.Result

	err := t.do(ctx, query, func() error {
		var err error

		res, err = t.q.ExecContext(ctx, query, args...)

		return err
	})

	return res, Map(err, t.mapErr)
}

// GetContext implements storage.Tx.
func (t *tx) GetContext(ctx context.Context, dest any, query string, args ...any) error {
	err := t.do(ctx, query, func() error {
		return t.q.GetContext(ctx, dest, query, args...)
	})

	// A context cancelled mid-query can close the result set early, which a
	// driver may report as "no rows". That is a cancellation, not an absence.
	if errors.Is(err, sql.ErrNoRows) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}

	return Map(err, t.mapErr)
}

// SelectContext implements storage.Tx.
func (t *tx) SelectContext(ctx context.Context, dest any, query string, args ...any) error {
	return Map(t.do(ctx, query, func() error {
		return t.q.SelectContext(ctx, dest, query, args...)
	}), t.mapErr)
}

// Rebind implements storage.Tx.
func (t *tx) Rebind(query string) string {
	return t.q.Rebind(query)
}

// NewTx wraps q as a storage.Tx whose errors go through mapErr.
//
// Every method rejects a statement whose first keyword (after a byte order
// mark, whitespace, semicolons, and SQL comments) starts or ends a transaction
// with storage.ErrTxControlStatement, without sending it. This check is
// best-effort, not a security boundary: callers own their SQL, and values are
// always bound. Only that first keyword is inspected: a multi-statement string
// such as "SELECT 1; COMMIT" passes. See WithInTx, and the adapter's own
// checks, for what catches it after the fact.
func NewTx(q Querier, mapErr MapFunc, opts ...Option) storage.Tx {
	t := &tx{q: q, mapErr: mapErr}

	for _, o := range opts {
		o(t)
	}

	return t
}

// txControlKeyword returns the transaction control keyword query starts with
// (BEGIN, START, COMMIT, END, ABORT, ROLLBACK not followed by TO, or PREPARE
// TRANSACTION), or "" when it starts with anything else.
func txControlKeyword(query string, nested bool) string {
	words := leadingWords(query, 3, nested)
	if len(words) == 0 {
		return ""
	}

	switch first := words[0]; first {
	case "BEGIN", "START", "COMMIT", "END", "ABORT":
		return first
	case "ROLLBACK":
		// ROLLBACK [TRANSACTION | WORK] TO [SAVEPOINT] name only undoes to a
		// savepoint; the transaction stays open.
		rest := words[1:]
		if len(rest) > 0 && (rest[0] == "TRANSACTION" || rest[0] == "WORK") {
			rest = rest[1:]
		}

		if len(rest) > 0 && rest[0] == "TO" {
			return ""
		}

		return first
	case "PREPARE":
		if len(words) > 1 && words[1] == "TRANSACTION" {
			return "PREPARE TRANSACTION"
		}
	}

	return ""
}

// utf8BOM is the UTF-8 byte order mark, which SQLite skips before a
// statement.
const utf8BOM = "\xef\xbb\xbf"

// leadingWords returns up to n leading upper-cased keywords of query,
// skipping byte order marks, whitespace, semicolons, `--` line comments (ended
// by a newline or a carriage return, as postgres ends them), and `/* */` block
// comments (nesting when nested is true). It stops at the first character
// that is not part of a keyword.
func leadingWords(query string, n int, nested bool) []string {
	var words []string

	for i := 0; i < len(query) && len(words) < n; {
		switch c := query[i]; {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' || c == ';':
			i++
		case strings.HasPrefix(query[i:], utf8BOM):
			i += len(utf8BOM)
		case strings.HasPrefix(query[i:], "--"):
			end := strings.IndexAny(query[i:], "\n\r")
			if end < 0 {
				return words
			}

			i += end + 1
		case strings.HasPrefix(query[i:], "/*"):
			end := blockCommentEnd(query, i, nested)
			if end < 0 {
				return words
			}

			i = end
		case isKeywordByte(c):
			j := i
			for j < len(query) && isKeywordByte(query[j]) {
				j++
			}

			words = append(words, strings.ToUpper(query[i:j]))
			i = j
		default:
			return words
		}
	}

	return words
}

// blockCommentEnd returns the index just past the block comment that starts
// at query[start] ("/*"), or -1 when it is not terminated. With nested, each
// inner "/*" needs its own "*/", as in postgres; otherwise the first "*/"
// ends it, as in SQLite.
func blockCommentEnd(query string, start int, nested bool) int {
	depth := 0

	for i := start; i+1 < len(query); {
		switch query[i : i+2] {
		case "/*":
			if depth == 0 || nested {
				depth++
			}

			i += 2
		case "*/":
			depth--
			i += 2

			if depth == 0 {
				return i
			}
		default:
			i++
		}
	}

	return -1
}

// isKeywordByte reports whether c can be part of an SQL keyword.
func isKeywordByte(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// Map types err: sql.ErrNoRows becomes storage.ErrNoRows, and anything else
// goes through mapErr (constraint and retryable driver errors). A nil or
// already typed error is returned unchanged, so mapping twice is harmless.
func Map(err error, mapErr MapFunc) error {
	if err == nil || isTyped(err) {
		return err
	}

	if errors.Is(err, sql.ErrNoRows) {
		return storage.ErrNoRows
	}

	return mapErr(err)
}

// isTyped reports whether err already carries one of the storage sentinels.
func isTyped(err error) bool {
	if _, ok := errors.AsType[*storage.ConstraintError](err); ok {
		return true
	}

	return errors.Is(err, storage.ErrNoRows) ||
		errors.Is(err, storage.ErrDeadlock) ||
		errors.Is(err, storage.ErrSerializationFailure)
}

// Run executes fn with t, then calls commit when fn returns nil, or rollback
// when fn returns an error or panics. A panic continues after rollback with
// its original value and stack. Commit errors go through mapErr.
//
// A Tx whose transaction the database ended (see WithInTx) is never
// committed: Run rolls back and returns storage.ErrTxAborted joined with fn's
// error.
//
// A context that is done by the time fn returns rolls the unit back even if
// fn returned nil: some drivers (go-sqlite3 on a pinned connection) would
// otherwise still run COMMIT. Tx methods likewise refuse a done context.
func Run(
	ctx context.Context,
	t storage.Tx,
	fn func(ctx context.Context, tx storage.Tx) error,
	commit func() error,
	rollback func() error,
	mapErr MapFunc,
) error {
	finished := false

	defer func() {
		// fn panicked (or called runtime.Goexit): undo the unit. The panic
		// keeps propagating because nothing here recovers it.
		if !finished {
			_ = rollback()
		}
	}()

	fnErr := fn(ctx, t)
	finished = true

	// The database already ended the transaction (see WithInTx): whatever fn
	// did after that was refused, so the unit must never report success.
	if a, ok := t.(interface{ aborted() bool }); ok && a.aborted() {
		fnErr = errors.Join(fnErr, storage.ErrTxAborted)
	}

	if fnErr == nil {
		fnErr = ctx.Err()
	}

	if fnErr != nil {
		if rbErr := rollback(); rbErr != nil {
			return errors.Join(fnErr, rbErr)
		}

		return fnErr
	}

	return Map(commit(), mapErr)
}
