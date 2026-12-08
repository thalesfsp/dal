package sqlite

import "sync/atomic"

// boundary is the commit and rollback hook state of one SQLite connection.
// Its hooks are registered on the connection once (see boundaryOf) and act
// only while a WithTx owns the connection (between arm and disarm):
//   - the commit hook vetoes every commit except WithTx's own final COMMIT,
//     so SQLite turns a COMMIT hidden in fn's SQL, or an autocommitted write
//     after fn ended the transaction, into a rollback;
//   - the rollback hook records any rollback WithTx did not issue, so the Tx
//     is dead (storage.ErrTxAborted) even when fn's SQL began a new
//     transaction straight after.
//
// The hook callbacks run on the goroutine executing the statement, inside
// SQLite; every field is atomic so the race detector and other goroutines
// reading ended see a consistent value. A nil *boundary (no hooks: built
// without cgo, or not a go-sqlite3 connection) is valid and does nothing.
type boundary struct {
	active      atomic.Bool // a WithTx owns the connection
	ownCommit   atomic.Bool // WithTx is running its own COMMIT
	ownRollback atomic.Bool // WithTx is running its own ROLLBACK
	ended       atomic.Bool // a rollback WithTx did not issue happened
}

// commitHook is SQLite's commit hook: non-zero turns the commit into a
// rollback.
func (b *boundary) commitHook() int {
	if b.active.Load() && !b.ownCommit.Load() {
		return 1
	}

	return 0
}

// rollbackHook is SQLite's rollback hook. It also fires for a commit the
// commit hook vetoed, which ends the transaction as well.
func (b *boundary) rollbackHook() {
	if b.active.Load() && !b.ownRollback.Load() {
		b.ended.Store(true)
	}
}

// arm starts guarding a transaction WithTx has just begun.
func (b *boundary) arm() {
	if b == nil {
		return
	}

	b.ended.Store(false)
	b.ownCommit.Store(false)
	b.ownRollback.Store(false)
	b.active.Store(true)
}

// disarm stops guarding, before the connection goes back to the pool, so
// plain statements on it commit as usual.
func (b *boundary) disarm() {
	if b == nil {
		return
	}

	b.active.Store(false)
	b.ownCommit.Store(false)
	b.ownRollback.Store(false)
}

// endedBehindOurBack reports whether a rollback WithTx did not issue
// happened since arm.
func (b *boundary) endedBehindOurBack() bool {
	return b != nil && b.ended.Load()
}

// own runs WithTx's own COMMIT (commit true) or ROLLBACK through stmt, with
// the matching hook told it is WithTx's.
func (b *boundary) own(commit bool, stmt func() error) error {
	if b == nil {
		return stmt()
	}

	flag := &b.ownRollback
	if commit {
		flag = &b.ownCommit
	}

	flag.Store(true)
	defer flag.Store(false)

	return stmt()
}
