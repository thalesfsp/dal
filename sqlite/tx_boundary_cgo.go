//go:build cgo

package sqlite

import (
	"runtime"
	"sync"
	"weak"

	"github.com/jmoiron/sqlx"
	"github.com/mattn/go-sqlite3"
)

// boundaries maps each go-sqlite3 connection to its hook state. The key is
// weak and the entry is deleted once the connection is collected, so a pool
// that opens and closes connections does not grow it.
//
// The hooks are registered once per connection, not per WithTx: go-sqlite3
// keeps every registered callback until the connection closes (registering
// nil does not release the previous one), so registering per transaction
// would leak two callbacks per WithTx on a long-lived pooled connection.
// Outside WithTx the hooks are inactive (see boundary.disarm).
var boundaries sync.Map // weak.Pointer[sqlite3.SQLiteConn] -> *boundary

// boundaryOf returns the hook state of conn's driver connection, registering
// the hooks on first use, or nil when conn is not a go-sqlite3 connection or
// cannot be reached.
func boundaryOf(conn *sqlx.Conn) *boundary {
	var b *boundary

	_ = conn.Raw(func(dc any) error {
		c, ok := dc.(*sqlite3.SQLiteConn)
		if !ok {
			return nil
		}

		key := weak.Make(c)

		if v, ok := boundaries.Load(key); ok {
			b, _ = v.(*boundary)

			return nil
		}

		b = &boundary{}
		c.RegisterCommitHook(b.commitHook)
		c.RegisterRollbackHook(b.rollbackHook)
		boundaries.Store(key, b)
		runtime.AddCleanup(c, func(k weak.Pointer[sqlite3.SQLiteConn]) { boundaries.Delete(k) }, key)

		return nil
	})

	return b
}
