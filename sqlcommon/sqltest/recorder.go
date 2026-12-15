//go:build cgo

// Package sqltest holds test helpers shared by the SQL adapters' tests. It is
// imported only from _test.go files.
package sqltest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync"

	"github.com/mattn/go-sqlite3"
)

// errNoContext is returned when the wrapped connection or statement lacks a
// context method.
var errNoContext = errors.New("sqltest: wrapped statement does not support contexts")

// Statement is one statement the driver received: its SQL text and the bound
// arguments, in order.
type Statement struct {
	Query string
	Args  []any
}

// Recorder records every statement a RecordingDriver prepares and runs.
type Recorder struct {
	mu    sync.Mutex
	stmts []Statement
}

// Statements returns a copy of what was recorded so far.
func (r *Recorder) Statements() []Statement {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]Statement(nil), r.stmts...)
}

// Reset forgets what was recorded so far.
func (r *Recorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.stmts = nil
}

func (r *Recorder) add(query string, args []driver.NamedValue) {
	values := make([]any, len(args))
	for i, a := range args {
		values[i] = a.Value
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.stmts = append(r.stmts, Statement{Query: query, Args: values})
}

// RecordingDriver is the SQLite driver with every statement recorded before it
// runs. Rewrite, when set, turns adapter-specific SQL into SQL SQLite accepts;
// the recorder sees the SQL before the rewrite.
type RecordingDriver struct {
	Recorder *Recorder
	Rewrite  func(query string) string

	real sqlite3.SQLiteDriver
}

// Register registers a RecordingDriver under name and returns its recorder.
// database/sql panics on a duplicate name, so call it once per name.
func Register(name string, rewrite func(string) string) *Recorder {
	rec := &Recorder{}
	sql.Register(name, &RecordingDriver{Recorder: rec, Rewrite: rewrite})

	return rec
}

// Open implements driver.Driver.
func (d *RecordingDriver) Open(name string) (driver.Conn, error) {
	c, err := d.real.Open(name)
	if err != nil {
		return nil, err
	}

	return &conn{real: c, d: d}, nil
}

// conn routes every statement through Prepare, so each one is recorded with
// its arguments. It deliberately does not implement ExecerContext or
// QueryerContext.
type conn struct {
	real driver.Conn
	d    *RecordingDriver
}

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	run := query
	if c.d.Rewrite != nil {
		run = c.d.Rewrite(query)
	}

	preparer, ok := c.real.(driver.ConnPrepareContext)
	if !ok {
		return nil, errNoContext
	}

	st, err := preparer.PrepareContext(ctx, run)
	if err != nil {
		return nil, err
	}

	return &stmt{real: st, query: query, rec: c.d.Recorder}, nil
}

func (c *conn) Close() error { return c.real.Close() }

func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	beginner, ok := c.real.(driver.ConnBeginTx)
	if !ok {
		return nil, errNoContext
	}

	return beginner.BeginTx(ctx, opts)
}

type stmt struct {
	real  driver.Stmt
	query string
	rec   *Recorder
}

func (s *stmt) Close() error  { return s.real.Close() }
func (s *stmt) NumInput() int { return s.real.NumInput() }

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), named(args))
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), named(args))
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	s.rec.add(s.query, args)

	st, ok := s.real.(driver.StmtExecContext)
	if !ok {
		return nil, errNoContext
	}

	return st.ExecContext(ctx, args)
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	s.rec.add(s.query, args)

	st, ok := s.real.(driver.StmtQueryContext)
	if !ok {
		return nil, errNoContext
	}

	return st.QueryContext(ctx, args)
}

func named(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}

	return out
}
