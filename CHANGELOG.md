# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Project Roadmap

- [ ] Add `BulkUpdate`; `BulkCreate` ships in v3.0.0.

## [Unreleased]

## [4.0.0] - 2026-12-15
### Changed (BREAKING)
- **Major module path bump to `github.com/thalesfsp/dal/v4`** and split heavy external-driver adapters, shared SQL helpers, and Elastic APM into independent nested Go modules:
  - Core root module `github.com/thalesfsp/dal/v4` keeps only `storage`, `tracing`, stdlib-only `memory` and `file` adapters, `adapter/*` shared/testing helpers, `internal/metrics`, and `internal/coreguard`.
  - Nested backend modules (zero unused driver bloat in core or sibling backends):
    - `github.com/thalesfsp/dal/bolt/v4`
    - `github.com/thalesfsp/dal/dynamodb/v4`
    - `github.com/thalesfsp/dal/elasticsearch/v4`
    - `github.com/thalesfsp/dal/mongodb/v4`
    - `github.com/thalesfsp/dal/mysql/v4`
    - `github.com/thalesfsp/dal/postgres/v4`
    - `github.com/thalesfsp/dal/redis/v4`
    - `github.com/thalesfsp/dal/s3/v4`
    - `github.com/thalesfsp/dal/sftp/v4`
    - `github.com/thalesfsp/dal/sqlite/v4`
  - Nested support modules: `github.com/thalesfsp/dal/sqlcommon/v4` and `github.com/thalesfsp/dal/elasticapm/v4`.
- Migrated all `dal` modules to `github.com/thalesfsp/customerror/v2` (`v2.3.0`), `github.com/thalesfsp/concurrentloop` (`v1.6.0`), and `github.com/thalesfsp/validation` (`v0.1.0`).
- Redacted `DataSourceName` (`json:"-"`) in SQL configs and enabled `concurrentloop.WithRedactItemInError(true)` + `concurrentloop.WithWaitOnCancel(true)` in `storage` fan-out loops.
- Decoupled adapter envelope unit tests from `go.elastic.co/apm` via `adapter/tracingtest`.

## [3.2.0] - 2026-12-08
### Added
- **Transactions for the SQL adapters `sqlite` and `postgres`.** Group several
  writes into one all-or-nothing unit with `storage.WithTx(ctx, s, opts, fn)`
  or the adapter's own `WithTx`. `fn` returning nil commits; an error rolls
  back and is returned intact (joined with the rollback error if that fails
  too); a panic rolls back and continues with the same value. A context that
  is done when `fn` returns rolls back too.
  - `storage.Tx`: `ExecContext`, `GetContext`, `SelectContext` (all with bind
    parameters) and `Rebind`. It never exposes `Commit` or `Rollback`.
  - `storage.TxOptions{Isolation, ReadOnly}`; nil means the defaults. Postgres
    passes both to the server (Serializable, read-only Repeatable Read, and
    `SELECT ... FOR UPDATE` work); SQLite accepts the default, Repeatable Read
    (satisfied by SQLite's always-serializable transactions), or Serializable
    level and enforces `ReadOnly` with `PRAGMA query_only`.
  - `storage.ITransactioner`, implemented by `*sqlite.SQLite` and
    `*postgres.Postgres`. It is not part of `IStorage`; `storage.WithTx`
    returns `storage.ErrTxUnsupported` for any other adapter.
- **Typed constraint errors.** `storage.ErrUniqueViolation`,
  `ErrForeignKeyViolation`, `ErrCheckViolation`, `ErrNotNullViolation`, and
  `*storage.ConstraintError{Kind, Constraint, Err}`, which matches its `Kind`
  with `errors.Is` and unwraps to the driver error (`*pq.Error`,
  `sqlite3.Error`). Returned inside `fn` and from COMMIT (deferred
  constraints). `Constraint` names the violated constraint, so two unique
  keys can be told apart: postgres reports the constraint name (e.g.
  `users_email_key`), SQLite what its message names (e.g. `users.email`;
  empty for FOREIGN KEY). A SQLite foreign key enforced by an action trigger
  (`ON DELETE RESTRICT`, reported as `SQLITE_CONSTRAINT_TRIGGER` with SQLite's
  exact `FOREIGN KEY constraint failed` message) is an
  `ErrForeignKeyViolation` too; a user trigger's `RAISE` message that merely
  contains that text is not.
- **Typed retryable errors.** `storage.ErrSerializationFailure` (postgres
  `40001`) and `storage.ErrDeadlock` (postgres `40P01`), wrapping the
  `*pq.Error`, in statements and at COMMIT. SQLite reports neither;
  contention there surfaces as `SQLITE_BUSY`.
- **Typed no-rows.** `storage.ErrNoRows`, returned by `Tx.GetContext` when no
  row matches; `errors.Is(err, sql.ErrNoRows)` also holds. A context cancelled
  mid-query returns the context error, never `ErrNoRows`. `Retrieve`'s
  not-found error is unchanged (an HTTP 404 `customerror`).
- **Transaction boundaries stay with `WithTx`.** A `tx` statement whose first
  keyword (after a byte order mark, whitespace and SQL comments, read as the
  database reads them: `--` ends at a newline or carriage return, and postgres
  block comments nest) is `BEGIN`, `START`, `COMMIT`, `END`, `ABORT`,
  `ROLLBACK` (not `ROLLBACK TO`) or `PREPARE TRANSACTION` is refused with
  `storage.ErrTxControlStatement` before it is sent; use `SAVEPOINT`,
  `RELEASE` and `ROLLBACK TO` instead. This check is best-effort, not a
  security boundary: only the first statement of a string is inspected, and
  callers own their SQL. On SQLite (cgo builds), commit and rollback hooks on
  the pinned connection hold the boundary without parsing SQL: while `fn`
  runs, a commit other than `WithTx`'s own is turned into a rollback (a
  `COMMIT` hidden in a multi-statement string fails with
  `SQLITE_CONSTRAINT_COMMITHOOK` and its work is undone), and a rollback
  `WithTx` did not issue (`INSERT OR ROLLBACK`, a trigger's
  `RAISE(ROLLBACK, ...)`, a hidden `ROLLBACK`, even one followed by `BEGIN`)
  ends the unit: later `tx` calls return `storage.ErrTxAborted` (which also
  matches `sql.ErrTxDone`) without running, and `WithTx` returns it too,
  never success. The hooks are inactive outside `WithTx`.
- `storage.Tx` methods take turns when called from several goroutines and are
  not re-entrant: calling one from a `sql.Scanner` inside another call on the
  same `Tx` deadlocks.

### Fixed
- **`postgres`, `sqlite`, `mysql`: `Retrieve`, `Create`, `Update`, and
  `Delete` bind values as parameters.** They built goqu statements in
  non-prepared mode, so ids and field values were written, escaped, into the
  SQL text. They now send `$N` (postgres) or `?` (sqlite, mysql) placeholders
  with the values as bind arguments. `List` and `Count` still run `Search` as
  raw SQL by design: never build `Search` from untrusted input.

### Changed
- `postgres`, `sqlite`, `mysql`: because CRUD now sends values as bind
  parameters (see Fixed), the driver converts them instead of goqu's SQL
  literals. What callers may notice: on `sqlite` a `[]byte` is stored as a
  BLOB, not text, and a nil `[]byte` as NULL, not `''`; a value built with
  `goqu.L("... ? ...", v)` is bound too, so postgres may need an explicit cast
  where it cannot infer the type (e.g. `$1::text IS NULL`); on `mysql` a
  `time.Time` is converted to the DSN's `loc` (UTC unless set) rather than
  always UTC: set `loc=UTC` to keep the previous behaviour. `sqlite` keeps
  goqu's default dialect (double-quoted identifiers), as in 3.1.1.
  `Tx.GetContext` returns `storage.ErrNoRows`, not `sql.ErrNoRows` itself:
  compare with `errors.Is`, never `==`.
- `sqlite`: a write transaction started by `WithTx` begins with
  `BEGIN IMMEDIATE` when the DSN sets no `_txlock`, so concurrent writers queue
  on the busy timeout instead of failing with `SQLITE_BUSY` on a lock upgrade.
  The DSN is not rewritten: `_txlock=deferred` (or `exclusive`) in the DSN
  chooses the mode, and transactions opened directly on `GetClient()` behave as
  before.

## [3.1.0] - 2026-11-20
### Changed
- **Elastic APM is now opt-in.** Until now every adapter imported
  `go.elastic.co/apm`, whose `init` builds `apm.DefaultTracer` from the
  `ELASTIC_APM_*` variables, starts its background goroutines and, one second
  later, starts polling the APM server (`http://localhost:8200` when unset) for
  config — in any program that imported `dal/v3/storage`, wanted or not — and
  every operation traced to it. The core packages now link no Elastic code and
  start nothing at init; by default, dal emits no APM spans, transactions or
  errors. No exported identifier changed, so every consumer compiles unchanged.
  **To keep dal's spans in Elastic APM, call `elasticapm.Enable()` once at
  start-up** (`import "github.com/thalesfsp/dal/v3/elasticapm"`).

### Added
- `tracing`: the dependency-free hook dal calls around every operation
  (`Tracer` with `Start`, `RecordError`, `LogFields`; `Set`, `Get`, `Noop`).
  The default is a no-op.
- `elasticapm`: the previous Elastic APM behaviour as a `tracing.Tracer`
  (`New`, `Enable`): spans named `<adapter>.<operation>`, the implicit
  transaction when the context carries none, error capture with span outcome
  `failure`, and the `trace.id` / `transaction.id` / `span.id` log fields.
- `internal/coreguard`: tests that fail if a core package links Elastic code
  again, or if anything Elastic runs at init.

### Fixed
- Every adapter's `New` handed its whole storage struct to the validator,
  which descends into nested structs by default — so construction walked the
  live driver client (a `mongo.Client`, a `redis.Client`, a `sqlx.DB` pool,
  an `ssh.Client`, an `aws.Config`) reading fields the driver's own
  background goroutines write. The race detector caught it on `s3`, where the
  SDK's credential `singleflight` goroutine mutates state validation was
  reading. Client fields are now `required,structonly` and the config fields
  holding live state are skipped, so the tag means what it always intended:
  must not be nil.
- `dynamodb.List` set `Select: COUNT` on its Scan input, which makes DynamoDB
  omit `Items` entirely — the operation could never return data, and the
  setting is invalid alongside a projection. Its pagination loop compared
  `LastEvaluatedKey` against nil rather than checking length.
- `elasticsearch.Count` decoded the search response without first checking it
  for an ES-side error, as every other operation does. An error response
  carries an `error` envelope and no `hits`, so a rejected query came back as
  a successful count of zero.
- `elasticsearch.List` asserted `hits.hits` in one chained type assertion, so
  a response missing `hits`, or carrying a non-object there, panicked instead
  of returning the "unexpected type" error already written for that case.
- `mysql.Create` and `postgres.Create` returned a failing post-hook's error
  raw instead of routing it through `customapm.TraceError`, so a failed
  create skipped APM's span-failure marking and left the created-failed
  counter untouched — it looked like a success in metrics. `sqlite.Create`
  had the same bug.
- `mongodb.New` reported ping failures as a bare `context deadline exceeded`:
  `retrier.RunCtx` returns the context's error when the deadline fires during
  a backoff sleep, discarding the attempt's cause. The last one is now joined
  with it.
- `s3.Create` had no `[]byte` case, so raw bytes fell through to the JSON
  branch and were stored base64-encoded. `Update` already handled them.
- `internal/shared.Unmarshal` passed `&v` (the address of its `any`
  parameter) to `json.Unmarshal`, so a non-pointer destination decoded into
  the interface box and returned success while the caller's value stayed
  untouched. It now passes `v` through, and such calls fail loudly.
- `file.Delete` returned early when the file was already gone, skipping the
  post-hook, the debug log and the success counter — an idempotent delete now
  runs the whole path.
- `file.Count` and `file.List` returned `0`/`[]` for a target directory that
  does not exist (`fs.Glob` yields no matches and no error). Both now stat the
  target first and surface the failure.
- `sftp.List` ignored `list.List.Search` despite documenting it — it now
  applies the glob, matching `sftp.Count`.
- `sftp.Create` reported write failures under the *update* operation label
  (copy-paste from `Update`).

### Added
- `bolt` storage, backed by bbolt: an embedded, persistent key-value store
  needing no external service. It fills the gap between `memory` (volatile)
  and `file` (one file per document). Buckets map to targets and are created
  on write; a missing bucket is an error on read rather than an empty result,
  so a typo in a target cannot masquerade as an empty store. `Delete` stays
  idempotent on a missing bucket, matching `file`, `sftp` and `memory`.
  `List` walks bbolt's cursor, which yields keys in byte order. The v3 list
  path collects all matches before applying sort, pagination and projection.
  `Close` matters more here than elsewhere: bbolt holds an exclusive lock on
  the database file, so a leaked handle blocks every later `Open` of the same
  path.
- Runnable examples for `bolt` and `memory`, checked by `go test` against
  their declared output.
- `sftp.Close` releases the SSH transport as well as the SFTP channel; the
  adapter retains it as `SFTP.Conn`. Closing only `Client` left the TCP+SSH
  session open for the lifetime of the process.
- Offline test suites for every adapter and the core packages, all running
  under `-race` without an external backend. The backends are faked
  in-process: an SSH server with the SFTP subsystem
  attached, a RESP2 server implementing exactly the commands the redis
  adapter sends, a mongo mock deployment driving the real driver, an
  Elasticsearch server with an in-memory index emulator, S3 and DynamoDB
  served through a custom transport that never opens a socket, and the
  mysql/postgres `driverName` seams pointed at sqlite.
- `SUGGESTIONS.md` — improvements, candidate new adapters, and the design
  changes found during the audit that are out of scope for a fix pass.

### Changed
- `memory.List` builds its JSON payload with a `strings.Builder` instead of
  repeated string concatenation (was O(n²) in the number of matched keys).

## [3.0.0] - 2026-07-31
### Breaking
- The module and all package imports moved to the `/v3` major-version path.
- `memory`, `file`, `sftp`, `bolt` and `redis` now honor `List`'s `Sort`,
  `Limit`, `Offset` and `Fields` parameters. A `list.New()` value defaults
  `Limit` to 10, so calls that previously returned every record can now return
  ten. `file`, `redis` and `sftp` list responses changed from key lists to
  decoded `ResponseList[T]` documents.
- Caller parameters are merged over validated operation defaults instead of
  replacing them wholesale. Non-zero caller fields now retain defaults for
  fields the caller did not set. The five in-process `List` post-processors
  currently use the original params for `Sort`, `Limit`, `Offset` and `Fields`;
  callers must pass a `list.New()` value or set those fields explicitly.
- `Close() error` is now part of `storage.IStorage`; `storage.ICloser` and the
  `storage.Close` helper were removed. Third-party implementations must add an
  idempotent `Close` method.
- `BulkCreate` was added to `storage.IStorage`. Third-party implementations
  must implement the method even if they return
  `storage.ErrBulkCreateNotImplemented`.
- `s3` and `dynamodb` migrated from `aws-sdk-go` v1 to
  `aws-sdk-go-v2`. Their exported `Config` aliases and DynamoDB helper types
  now have SDK v2 shapes.
- `mongodb` migrated from `mongo-driver` v1 to v2. Its exported `Config` alias
  now refers to the v2 driver's `options.ClientOptions`.
- `dynamodb.New`, `NewWithTable` and `NewWithDynamicTable` accept functional
  options and apply them before validation.
- `redis.Retrieve` returns Not Found for a stored zero-byte value instead of
  succeeding without decoding anything.

### Added
- A documented `BulkCreate` partial-failure contract, original-input-index
  result types, and a chunking helper. All twelve adapters implement it: native
  multi-row `INSERT` for `mysql`/`postgres`/`sqlite`, unordered `InsertMany` for
  `mongodb`, `_bulk` for `elasticsearch`, `BatchWriteItem` with
  `UnprocessedItems` retry for `dynamodb`, and pipelining for `redis`.
  `bolt` batches writes in bounded bbolt transactions; `file` and `memory`
  loop over single writes, while `s3` and `sftp` do so with bounded
  concurrency. Failures are reported by original input index, and that index
  survives internal chunking, retries and bounded concurrency.
- Real, idempotent `Close` implementations for all twelve adapters, including
  both the SFTP channel and SSH transport for `sftp` and the database handle
  for `bolt`.

### Changed
- All six non-bulk operation methods in all twelve adapters now use the generic
  `internal/envelope.Run[P,R]` helper for params, target resolution, hooks,
  tracing, logging, counters and error reporting. Cross-adapter regression
  tests added before the refactor pin that observable behavior; additional bulk
  tests cover aggregate error unwrapping and pending-item failure fan-out.

### Fixed
- `bolt.List` no longer truncates its cursor at `Limit` before sorting. It now
  sorts the full matched set before pagination, rather than returning the N
  records it happened to encounter instead of the N smallest or largest.
- Functional options passed to DynamoDB constructors can satisfy required
  fields because they run before validation; invalid option results are still
  rejected.
- Redis distinguishes a zero-byte stored value from valid non-empty JSON such
  as `{}`, `[]`, `""` and `null`.

### Security
- `go.opentelemetry.io/otel/sdk` was bumped to v1.43.0 to fix the BSD `kenv`
  PATH-hijack issue. That security commit shipped in v2.2.3, before the v3
  branch diverged, so v3 retains the patched dependency baseline.
- Migrating away from `aws-sdk-go` v1 removes the affected S3 Crypto code for
  `GO-2022-0646` (CBC padding oracle) and `GO-2022-0635` (in-band key
  negotiation) from the dependency graph.

## [2.2.0] - 2026-07-05
### Changed
- All dependencies upgraded to their latest Go 1.24-compatible releases
  (testify v1.11.1, go-redis v9.21.0, go-elasticsearch v8.19.6, go-sqlite3
  v1.14.47, mongo-driver v1.17.9, mysql v1.10.0, pq v1.12.3, sftp v1.13.10,
  aws-sdk-go v1.55.8, x/crypto v0.48.0, x/text v0.34.0, and all transitive
  modules). The `go` directive moved from 1.23 to 1.24 (CI updated to match).
  Note: `aws-sdk-go` v1 and `mongo-driver` v1 are deprecated upstream in
  favor of their v2 modules — migrating is a separate, breaking effort.

### Fixed
- **Races/leaks**
  - The package-level `singleton` in every adapter is now guarded by a
    mutex — concurrent `New`/`Get`/`Set` no longer race.
  - APM transactions implicitly started by operations (when the incoming
    context carried none) are now ended, so they are reported instead of
    leaking pooled objects.
  - `s3.Retrieve` closes the response body; `s3.Create`/`Update` honor the
    context (`UploadWithContext`).
  - `redis.New`, `mongodb.New` and `sftp.New` close the client/connection
    on ping/validation failure instead of leaking pools, topology
    goroutines, or SSH sessions.
  - `file.Create` no longer leaks a file descriptor per `CreateIfNotExist`
    call, and write paths surface `Close` errors instead of dropping them.
  - Connection retries (`retrier.RunCtx`) now honor context cancellation
    instead of sleeping through the full backoff schedule.
- **Correctness**
  - Fan-out helpers (`CountFromMany`, `RetrieveFromMany`, `CreateIntoMany`,
    `CreateMany`, `RetrieveMany`, …) no longer silently drop zero-valued
    results (a legitimate count of `0`, an all-zero document, an empty ID).
  - `RetrieveFromMany` returns all aggregated errors, not a
    nondeterministically-chosen single one.
  - SQL adapters (postgres/sqlite/mysql): the `target` (table name) is now
    validated before being interpolated into the default `Count`/`List`
    queries — closing a SQL-injection hole; `Update` of a nonexistent row
    returns 404 (was silent success), matching `Retrieve`; postgres uses
    its registered goqu dialect.
  - `mongodb.List` no longer panics on nil params; `mongodb.Update` returns
    404 when nothing matched.
  - `elasticsearch.Count` emits `track_total_hits` again (counts were
    silently capped at 10k); routing params are honored (condition was
    inverted); double error-counting in `Query` removed.
  - `dynamodb.Count` paginates over `LastEvaluatedKey` (was undercounting
    tables larger than one scan page) and uses `Select: COUNT`; expression
    placeholders are sanitized so attribute names with dashes/dots work;
    `List` no longer sends an invalid `Limit: 0`; `New` no longer discards
    the `region` argument when a custom config lacks one.
  - `s3.New` returns an error instead of `log.Fatal`-ing the host process,
    and no longer silently returns a singleton configured for a different
    bucket; `s3.Retrieve` maps missing objects to 404.
  - `sftp.New` accepts the documented `host:port` address form; `sftp.Count`
    honors the search glob and no longer mutates the caller's params.
  - `redis.Count` uses non-blocking `SCAN` instead of `KEYS` and treats an
    empty search as match-all; `redis.Update` failures increment the update
    (not count) metric.
  - `memory.Count`/`List` honor the documented `Search` glob; `memory.Retrieve`
    errors on non-`[]byte` stored values instead of silently succeeding.
  - `memory.Create`/`redis.Create` reject empty IDs (which would have
    created unaddressable records).
  - `file.Create` no longer panics on nil params and resolves the
    storage-level `Target` fallback in `CreateIfNotExist`; `file.Retrieve`
    failures increment the retrieve (not delete) metric.
  - `storage.Mock` methods return an error when unset instead of panicking
    inside fan-out goroutines (which crashed the whole process).
  - `customapm.TraceError` is nil-safe.

### Added
- Offline unit/e2e test suites (happy, bad, and edge paths) for the memory,
  file, sqlite (real database), storage fan-out, customapm, dynamodb
  expression-builder, and elasticsearch query-builder surfaces — all running
  under `-race` with no external infrastructure.

## [2.1.1] - 2026-05-21
### Fixed
- `elasticsearch.parseResponseBodyError` now surfaces the full `caused_by`
  chain and the first `root_cause` entry in addition to the top-level
  `reason`. Previously, errors like `search_phase_execution_exception`
  surfaced only the misleading `"all shards failed"` text while the
  actionable detail (e.g. `"Result window is too large..."`) was dropped.
  The top-level reason still comes first so existing substring matchers
  remain compatible.
- `ResponseError.Status` is now populated from the ES response (was a
  latent bug — silently zero before).

### Added
- `ResponseErrorFromESReason` gained typed `Type`, `CausedBy` and
  `RootCause` fields so callers can inspect the chain programmatically
  in addition to the enriched `Reason` string.

## [1.0.0] - 2023-02-08
### Added
- First release.
