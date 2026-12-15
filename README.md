# dal

`dal` defines a common Go storage interface for CRUD, list, count, and bulk-create operations. Twelve adapters implement that interface for embedded, filesystem, database, cache, search, and cloud backends; callers can use a concrete adapter or program against `storage.IStorage`. The package also provides concurrent single- and multi-storage helpers, operation hooks, counters, logging, and a tracing hook. Elastic APM instrumentation is opt-in (see [Tracing](#tracing)); the core packages link no Elastic code.

## Install

```sh
go get github.com/thalesfsp/dal/v4/storage
```

Root `github.com/thalesfsp/dal/v4` only includes core interfaces (`storage`, `tracing`) and the zero-dependency `memory` and `file` adapters. Install only the backend or telemetry submodules you use (for example `go get github.com/thalesfsp/dal/postgres/v4`, `go get github.com/thalesfsp/dal/sqlite/v4`, `go get github.com/thalesfsp/dal/elasticapm/v4`). Go 1.26.11 or later is required. Local development and CI use Go 1.26.11. Run `mise exec -- make ci` to run the same lint, race tests, and coverage report as hosted CI. Hosted CI also runs the existing integration suite against its service containers. Run `mise run vuln` for the pinned vulnerability scan.

## Adapters

| Package | Backend and use |
| --- | --- |
| `bolt` | bbolt: an embedded, persistent key/value database in one file. |
| `dynamodb` | AWS DynamoDB tables. |
| `elasticsearch` | Elasticsearch indices. |
| `file` | The local filesystem, with one file per document. |
| `memory` | A volatile, in-process `sync.Map`. |
| `mongodb` | MongoDB databases and collections. |
| `mysql` | MySQL tables through `database/sql` and `sqlx`. |
| `postgres` | PostgreSQL tables through `database/sql` and `sqlx`. |
| `redis` | Redis keys and values. |
| `s3` | Objects in an AWS S3 bucket. |
| `sftp` | Files on a remote SFTP server. |
| `sqlite` | SQLite tables through `database/sql` and `sqlx`. |

## Example

This example uses the in-process `memory` adapter and performs Create → Retrieve → List → Count → Update → Delete. It follows the runnable examples in `memory/example_test.go` and needs no external service.

```go
package main

import (
	"context"
	"fmt"

	"github.com/thalesfsp/dal/v4/memory"
	"github.com/thalesfsp/params/v2/count"
	"github.com/thalesfsp/params/v2/create"
	"github.com/thalesfsp/params/v2/customsort"
	"github.com/thalesfsp/params/v2/delete"
	"github.com/thalesfsp/params/v2/list"
	"github.com/thalesfsp/params/v2/retrieve"
	"github.com/thalesfsp/params/v2/update"
)

type book struct {
	ID    string `json:"id"`
	Title string `json:"title"`
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := context.Background()

	strg, err := memory.New(ctx)
	must(err)
	defer func() { must(strg.Close()) }()

	id, err := strg.Create(ctx, "book-dune", "", &book{
		ID: "book-dune", Title: "Dune",
	}, &create.Create{})
	must(err)
	fmt.Println("created", id)

	var got book
	must(strg.Retrieve(ctx, id, "", &got, &retrieve.Retrieve{}))
	fmt.Println("retrieved", got.Title)

	var books memory.ResponseList[book]
	must(strg.List(ctx, "", &books, &list.List{
		Search: "book-*",
		Sort:   customsort.SortSlice{{"id", customsort.Asc}},
	}))
	fmt.Println("listed", len(books.Items))

	n, err := strg.Count(ctx, "", &count.Count{Search: "book-*"})
	must(err)
	fmt.Println("counted", n)

	must(strg.Update(ctx, id, "", &book{
		ID: "book-dune", Title: "Dune Messiah",
	}, &update.Update{}))
	fmt.Println("updated", id)

	must(strg.Delete(ctx, id, "", &delete.Delete{}))
	fmt.Println("deleted", id)
}
```

## Lifecycle

`Close() error` is part of `storage.IStorage`, and every shipped adapter implements it. `Close` is idempotent: the first call attempts to release the resources the adapter owns, and later calls return `nil`.

Closing `bolt` is a correctness requirement. bbolt holds an exclusive lock on its database file while it is open, so an unclosed storage blocks every later `Open` of that path for the process lifetime.

## List parameters

`list.List` exposes `Sort`, `Limit`, `Offset`, and `Fields`. `list.New()` sets **`Limit` to 10 by default**. `bolt`, `file`, `memory`, `redis`, and `sftp` merge caller params over those defaults, then apply the merged values in the order sort, paginate, then project. A literal such as `&list.List{Sort: ...}` therefore inherits the default limit; a nil params pointer applies none of these four fields. `memory.List` has no defined order unless `Sort` is set because it ranges a `sync.Map`.

`elasticsearch` and `mongodb` translate all four fields. `dynamodb` sends `Limit` and a `Fields` projection to `Scan`, skips `Offset` items client-side while consuming paginated results, and does not use `Sort`. The SQL adapters execute `Search` as the query, unparameterized, and do not translate the four structured fields: never build `Search` from untrusted input. (`Retrieve`, `Create`, `Update` and `Delete` bind every value as a parameter.) `s3.List` does not apply them.

## Bulk create

`BulkCreate` is part of `storage.IStorage`, and all twelve adapters implement it. The implementations use multi-row `INSERT` for the SQL adapters, bounded bbolt write transactions for `bolt`, unordered `InsertMany` for `mongodb`, `_bulk` for `elasticsearch`, `BatchWriteItem` for `dynamodb`, and pipelining for `redis`. `file` and `memory` loop over single writes; `s3` and `sftp` do the same with bounded concurrency. All use the same result contract.

Its contract is explicit:

- It is **not atomic**. Successful writes remain committed when other items fail, and a post-hook failure does not roll back the write.
- Processing order and result-slice order are **not guaranteed**. Backends may chunk, parallelize, or reorder work.
- Every input is reported exactly once by its original zero-based input index in either `BulkResult.Succeeded` or `BulkResult.Failures`; failures retain their underlying errors.
- Any unsuccessful item produces an inspectable `*storage.BulkError`. If processing stops, unattempted items are failures carrying the stopping error and `BulkResult.Stopped` is true.
- Empty input succeeds with an empty result, even with an already-cancelled context. IDs must be non-empty. For duplicate IDs, the value that remains is unspecified.

Inspect the result before retrying so already-successful writes are not repeated.

## Transactions

`sqlite` and `postgres` run several statements as one all-or-nothing unit. `fn` returning nil commits; an error rolls back and comes back intact; a panic rolls back and re-panics. Inside `fn`, use `tx` (bind parameters only, never interpolated values), not the adapter's own methods: nested transactions are not supported, and on SQLite an adapter write from inside `fn` waits on the transaction's lock and fails.

```go
s, err := sqlite.New(ctx, "file:app.db?_busy_timeout=5000&_journal_mode=WAL&_foreign_keys=on")
if err != nil {
	return err
}
defer s.Close()

if _, err := s.Client.ExecContext(ctx, "CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT NOT NULL)"); err != nil {
	return err
}

insert := func(ids ...string) func(ctx context.Context, tx storage.Tx) error {
	return func(ctx context.Context, tx storage.Tx) error {
		for _, id := range ids {
			if _, err := tx.ExecContext(ctx, tx.Rebind("INSERT INTO users (id, name) VALUES (?, ?)"), id, "user "+id); err != nil {
				return err // rolls the whole unit back
			}
		}

		return nil // commits
	}
}

err = storage.WithTx(ctx, s, nil, insert("a", "b")) // nil: both rows committed

err = storage.WithTx(ctx, s, nil, insert("c", "a")) // "a" collides: "c" is rolled back too
fmt.Println(errors.Is(err, storage.ErrUniqueViolation)) // true
```

The same flow runs as `ExampleSQLite_WithTx` in `sqlite/example_tx_test.go`.

- **Typed errors.** Constraint violations come back as `*storage.ConstraintError`, matching `storage.ErrUniqueViolation`, `ErrForeignKeyViolation`, `ErrCheckViolation` or `ErrNotNullViolation` with `errors.Is`; `errors.As` still reaches the driver error (`*pq.Error`, `sqlite3.Error`). Its `Constraint` field tells two unique keys apart: the constraint name on postgres (`users_email_key`), what the error message names on SQLite (`users.email`). A SQLite `ON DELETE RESTRICT` violation is `ErrForeignKeyViolation` too.
- **Retryable errors.** A postgres serialization failure (`40001`) matches `storage.ErrSerializationFailure` and a deadlock (`40P01`) `storage.ErrDeadlock`, in a statement or at COMMIT; retry the whole `WithTx`. `errors.As` still reaches the `*pq.Error`. SQLite has neither: contention there is `SQLITE_BUSY`.
- **Boundaries.** `tx` refuses `BEGIN`, `START`, `COMMIT`, `END`, `ABORT`, `ROLLBACK` and `PREPARE TRANSACTION` with `storage.ErrTxControlStatement`, before sending them (a leading byte order mark, comments and case do not matter); `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` work. This keyword check is best-effort, not a security boundary: it reads only a string's first statement, and you own the SQL you pass (values are always bound). So never put transaction control in a multi-statement string: on postgres nothing catches it. On SQLite, commit and rollback hooks hold the boundary without parsing SQL: while `fn` runs, any commit other than `WithTx`'s own is turned into a rollback (a hidden `COMMIT` fails and its work is undone), and any rollback `WithTx` did not issue (`INSERT OR ROLLBACK`, `RAISE(ROLLBACK, ...)`, a hidden `ROLLBACK`) ends the unit even if a `BEGIN` follows it: later `tx` calls and `WithTx` return `storage.ErrTxAborted`, never success. `RAISE(ABORT, ...)` fails only its statement.
- **One call at a time.** `tx` methods may be called from several goroutines, which take turns, but are not re-entrant: never call `tx` from a `sql.Scanner` running inside another `tx` call (it deadlocks), and never let a `sql.Scanner` panic (database/sql then blocks closing the rows, so `WithTx` cannot roll back).
- **No rows.** `tx.GetContext` returns `storage.ErrNoRows` when nothing matches; `errors.Is(err, sql.ErrNoRows)` holds too. A cancelled context comes back as the context error, never as no-rows.
- **Options.** `&storage.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}`; nil means the defaults. Postgres passes both to the server. SQLite accepts the default, Repeatable Read (its transactions are always serializable, which satisfies it) or Serializable, rejects other levels, and enforces `ReadOnly` with `PRAGMA query_only`.
- **SQLite locking.** A write transaction begins with `BEGIN IMMEDIATE`, so concurrent writers, in this process or another, queue on `_busy_timeout`; set `_txlock=deferred` in the DSN to opt out. DDL and `PRAGMA user_version` commit and roll back with the unit.
- Other adapters do not implement `storage.ITransactioner`; `storage.WithTx` returns `storage.ErrTxUnsupported` for them.

## Tracing

Every operation runs inside a span started on the installed `tracing.Tracer`, and every failure is reported to it. **By default that tracer does nothing**: `storage`, `tracing` and every adapter except `elasticsearch` import no Elastic code; the `elasticsearch` adapter imports its Elasticsearch client but not APM; and nothing is started at init. `internal/coreguard` fails the build if that regresses.

To send dal's spans, errors and log-correlation fields (`trace.id`, `transaction.id`, `span.id`) to Elastic APM, enable it once at start-up, before the first operation:

```go
import "github.com/thalesfsp/dal/elasticapm/v4"

elasticapm.Enable() // uses apm.DefaultTracer, configured by the ELASTIC_APM_* variables

// or, with a tracer of your own:
tracing.Set(elasticapm.New(myTracer))
```

Only a program that imports `elasticapm` links `go.elastic.co/apm` and pays its init cost (`apm.DefaultTracer`, its background goroutines, and polling the APM server for config). Any other backend implements the three-method `tracing.Tracer` interface and calls `tracing.Set`.

## Contributing

1. Fork
2. Clone
3. Create a branch
4. Make changes following the same standards as the project
5. Run `make ci`
6. Create a merge request
