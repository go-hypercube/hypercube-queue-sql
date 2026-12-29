# Hypercube SQL Queue

A durable [`database/sql`](https://pkg.go.dev/database/sql) implementation of the [go-hypercube queue contract](https://pkg.go.dev/github.com/go-hypercube/go-hypercube/queue).

The driver implements the core `queue.Queue` interface and every optional queue capability:

- `queue.VisibilityExtender`
- `queue.RedriveProvider`
- `queue.StatsProvider`

## Features

- PostgreSQL, MySQL, and SQLite dialects behind the standard `database/sql` API
- Concurrent producers and workers across processes sharing a database and storage namespace
- Atomic message claims and delivery-specific settlement tokens
- Delayed push and retry
- Per-message or default visibility timeouts
- At-least-once redelivery after lease expiry or worker failure
- Explicit dead-letter storage and programmatic redrive
- Batch operations with partial-error reporting
- Global retained-message ID uniqueness within a storage namespace
- Lossless opaque string and byte storage, including NUL and invalid UTF-8 bytes
- Independent message, payload, and metadata snapshots at ownership boundaries
- Queue discovery and per-state statistics
- Database-server time for delay and visibility decisions
- No automatic retry limit, dead-letter policy, retention expiry, or background goroutines

## Requirements

| Dialect | Minimum | Claim strategy |
| --- | --- | --- |
| PostgreSQL | 9.5+ | `SELECT ... FOR UPDATE SKIP LOCKED` |
| MySQL | 8.0+ with InnoDB | `SELECT ... FOR UPDATE SKIP LOCKED` |
| SQLite | 3.35+ | atomic `UPDATE ... RETURNING` |

The package does not import a SQL database driver. Your application must register the PostgreSQL, MySQL, or SQLite `database/sql` driver it uses.

## Installation

```sh
go get github.com/go-hypercube/hypercube-queue-sql
```

## Quick start

```go
package main

import (
    "github.com/go-hypercube/go-hypercube/database"
    "context"
    "database/sql"
    "errors"
    "log"
    "time"

    "github.com/go-hypercube/go-hypercube/queue"
    sqlqueue "github.com/go-hypercube/hypercube-queue-sql"
    _ "github.com/jackc/pgx/v5/stdlib"
)

func main() {
    ctx := context.Background()

    db, err := sql.Open("pgx", "postgres://user:password@localhost/app")
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    q, err := sqlqueue.New(db, database.Postgres,
        sqlqueue.WithStorageNamespace("myapp"),
        sqlqueue.WithPollingTimeout(2*time.Second),
        sqlqueue.WithPollingInterval(25*time.Millisecond),
        sqlqueue.WithDefaultVisibilityTimeout(30*time.Second),
    )
    if err != nil {
        log.Fatal(err)
    }

    // Run this during deployment or startup before queue traffic begins.
    if err := q.Migrate(ctx); err != nil {
        log.Fatal(err)
    }

    msg := &queue.Message{
        QueueName: "emails",
        Namespace: "app",
        JobName:   "send-welcome-email",
        Payload:   []byte(`{"user_id":42}`),
    }
    if err := q.Push(ctx, msg); err != nil {
        log.Fatal(err)
    }

    messages, err := q.Pop(ctx, "emails", 10)
    if errors.Is(err, queue.ErrEmpty) {
        return
    }
    if err != nil {
        log.Fatal(err)
    }
    for _, delivery := range messages {
        // Process delivery.Payload. Handlers must be idempotent.
        if err := q.Ack(ctx, delivery); err != nil {
            log.Fatal(err)
        }
    }
}
```

`New` validates local configuration only. It does not contact the database, run migrations, start goroutines, or take ownership of `*sql.DB`. The caller closes the database after all producers and workers stop.

## Schema setup

Call `Migrate(ctx)` before first use:

```go
if err := q.Migrate(ctx); err != nil {
    return err
}
```

`Migrate` executes idempotent `CREATE TABLE IF NOT EXISTS` and index statements for the selected dialect. It creates one table named:

```text
hypercube_queue_messages
```

Applications that manage schema changes through an external migration system may copy the dialect-specific DDL from `dialect.go` into that system instead. Do not modify queue rows directly while workers are active; state transitions depend on the table constraints and delivery-token predicates.

## Configuration

| Option | Default | Behavior |
| --- | --- | --- |
| `WithStorageNamespace` | `hypercube:queue` | Isolates messages, IDs, queues, and leases inside a shared table. Instances using the same database and namespace share queue state. |
| `WithPollingTimeout` | `1s` | Maximum wait by an empty `Pop`. Non-positive values check once and return `queue.ErrEmpty` when no message is visible. |
| `WithPollingInterval` | `25ms` | Delay between empty database checks. Non-positive option values are ignored. |
| `WithDefaultVisibilityTimeout` | `30s` | Lease used only when `Message.VisibilityTimeout` is zero. Non-positive option values are ignored. |

A single `Pop` claims at most 256 messages to bound transaction and lock duration. Returning fewer than the caller's `maxMessages` is permitted by the queue contract.

Use the same default visibility timeout across workers sharing a storage namespace. An explicit nonzero `Message.VisibilityTimeout` always overrides the driver default.

## Message lifecycle

```text
Push             -> pending
Pop              -> pending/expired lease -> in-flight
Ack              -> in-flight -> removed
Retry            -> in-flight -> pending
DeadLetter       -> in-flight -> dead
ExtendVisibility -> in-flight -> in-flight
Redrive          -> dead -> pending
```

### Push

For every successfully enqueued item, the driver:

- generates a collision-resistant ID when `Message.ID` is empty;
- snapshots all message fields and opaque bytes;
- resets the stored attempt count to zero;
- ignores caller-provided `DriverData`;
- applies `Delay` from database-server time.

IDs are globally unique across all queues and retained states in one storage namespace. A duplicate ID fails that batch item with `queue.ErrAlreadyExists` and does not modify the existing row. Ack removes the row and releases the ID for reuse. Dead-lettered IDs stay reserved until redrive followed by Ack.

### Pop and visibility

`Pop` waits until at least one message is visible, its configured polling timeout expires, or the context ends. An empty database response before the timeout does not end the call; the driver continues polling.

Every successful claim atomically:

- increments `Attempt`;
- resets `Delay` to zero;
- moves the row to in-flight state;
- generates a fresh opaque delivery token;
- sets a visibility deadline.

Pending rows become visible after their push/retry delay. In-flight rows become visible again after their lease expires. An old delivery becomes stale as soon as its deadline expires, even before another worker reclaims the row.

`Ack`, `Retry`, `DeadLetter`, and `ExtendVisibility` match the logical ID, queue, current token, in-flight state, and unexpired deadline. A stale, foreign, or already-settled delivery returns `queue.ErrNotFound` and cannot alter a newer delivery.

### Retry

`Retry` snapshots the delivery's current `Payload`, `Extra`, and `Delay`, preserves its current attempt count, clears the lease, and schedules it from database-server time. Because `Pop` resets `Delay`, retry is immediate unless the caller explicitly assigns a new delay.

The driver never enforces an attempt limit and never decides that a message should be dead-lettered.

### Dead-letter and redrive

`DeadLetter` atomically snapshots the latest caller-controlled payload, metadata, and delay before moving the row to dead state. Dead rows are retained indefinitely and are not returned by ordinary `Pop` calls.

`Redrive` preserves the ID, queue name, namespace, job name, payload, extra metadata, and configured visibility timeout. It resets attempt and delay to zero, clears old delivery state, and makes the message immediately eligible. The next delivery has `Attempt == 1` and a new token.

Large redrive requests are split into transactions of at most 256 rows. If a later chunk fails, the method returns the count committed by earlier chunks with the error.

### Visibility extension

`ExtendVisibility(ctx, extension, msg)` replaces the current deadline with database-server time plus `extension`. It does not add to the previous deadline and does not persist caller payload or metadata changes. `extension` must be positive.

## Batch errors

`Push`, `Ack`, `Retry`, and `DeadLetter` process items independently. Valid items can succeed while nil, duplicate, stale, or infrastructure-failing items are collected into one `*queue.BatchError` with their original indices and message pointers.

```go
err := q.Retry(ctx, messages...)
var batchErr *queue.BatchError
if errors.As(err, &batchErr) {
    for _, item := range batchErr.Failed {
        log.Printf("item %d: %v", item.Index, item.Err)
    }
}
```

Empty batches return `nil` without consulting the context or database. Context cancellation is returned as an operation-level error rather than being hidden inside `BatchError`.

## Time and data representation

Scheduling timestamps are represented as database-server UTC epoch microseconds. PostgreSQL and MySQL provide microsecond clock values; SQLite's effective clock resolution is normally milliseconds and depends on its VFS, even though the stored unit is microseconds. Positive delays and leases are rounded upward to the next microsecond so they do not become visible early relative to the backend clock. The original Go `time.Duration` values are stored separately as signed nanoseconds and round-trip exactly.

`ID`, `QueueName`, `Namespace`, and `JobName` are stored as binary data. `Payload` and `Extra` preserve arbitrary bytes and preserve the distinction between nil and a non-nil empty slice. SHA-256 fingerprints provide fixed-size indexed keys for storage namespaces, IDs, and queue names; raw values are also matched in queries.

## Concurrency and durability

PostgreSQL and MySQL workers use row locks with `SKIP LOCKED`, allowing workers to claim different rows without waiting on one another. SQLite uses atomic `UPDATE ... RETURNING`; SQLite still serializes writers according to its normal locking model.

For SQLite deployments with concurrent producers or workers, configure a finite busy timeout and normally use WAL mode. For example, driver-specific DSN options may include `_busy_timeout=5000&_journal_mode=WAL`. SQLite remains best suited to single-host and modest-concurrency workloads.

The queue reports success only after the relevant statement or transaction commits. Its durability is therefore the durability supplied by the database and its replication, journaling, backup, and failover configuration. Configure finite connection and statement timeouts appropriate for your SQL driver.

All operations use context-aware `database/sql` methods. Once a statement or commit has been submitted, a cancellation error is an unknown outcome—not proof that the database rolled the operation back. Reconcile uncertain pushes by message ID and uncertain settlements through normal stale-delivery behavior.

Delivery is at least once. A worker can complete its side effect and fail before Ack commits, causing later redelivery. Job handlers must be idempotent.

## Statistics

`Queues` lists queues retaining pending, in-flight, or dead messages. `Stats` reports:

- `Ready`: pending rows whose delay elapsed plus expired leases;
- `Delayed`: pending rows whose delay has not elapsed;
- `InFlight`: rows with an active, unexpired lease;
- `Dead`: retained dead-letter rows.

Unknown queues return `queue.QueueStats{Name: queueName}`. Statistics are for observability, not correctness decisions; another worker may change the state immediately after the query.

## Testing

The integration suite uses a temporary SQLite database and does not require an external database server:

```sh
go test ./...
go test -race -count=1 ./...
go vet ./...
```

Production deployments should additionally run integration tests against the exact PostgreSQL or MySQL server and `database/sql` driver versions they use.

## Testing with CI services

Run ordinary tests without service variables:

```sh
go test -race -count=1 -timeout=5m -v ./...
make lint
```

The following variables configure tests only. An unset variable skips its live suite; a configured but unreachable service fails readiness. CI runs the live suites alongside the existing unit tests.

```sh
docker run --rm -d --name hc-test-postgres -p 15432:5432 -e POSTGRES_DB=hypercube_test -e POSTGRES_USER=hypercube -e POSTGRES_PASSWORD=localtest postgres:18
docker run --rm -d --name hc-test-mysql -p 13306:3306 -e MYSQL_DATABASE=hypercube_test -e MYSQL_USER=hypercube -e MYSQL_PASSWORD=localtest -e MYSQL_RANDOM_ROOT_PASSWORD=yes mysql:8.4

# Wait until pg_isready and mysqladmin ping succeed, then:
export POSTGRES_DSN='postgres://hypercube:localtest@127.0.0.1:15432/hypercube_test?sslmode=disable'
export MYSQL_DSN='hypercube:localtest@tcp(127.0.0.1:13306)/hypercube_test?parseTime=true&loc=UTC'
go test -race -count=1 -timeout=5m -v ./...
```

Live suites use unique namespaces or resource names and bounded contexts. Cleanup removes only test-owned resources; shared adapter schema tables remain. To check repeatability, run the same command with `-count=2`. Container checks require Docker-capable execution or GitHub Actions.

## Payload encoding

The driver preserves `Message.PayloadEncoding` as opaque uint8 metadata, including
unknown values, through delivery, retries, lease expiration, dead letters and
redrive. Payload bytes are never decrypted or re-encrypted by the driver.
Run `Migrate` before starting producers/workers. The table definition includes
the non-null integer `payload_encoding` column with default zero. `Migrate`
creates the current schema; it does not upgrade older schemas. Reads validate
the uint8 range and preserve unknown in-range encodings.

Shared application cache and queue are optional. Injected resources remain caller-owned. This queue uses its own SQL connection; the application can omit shared SQL and cache. Application shutdown leaves the pool open.

Local CI compatibility: run `make ci-check` before pushing changes. See
[local CI checks](docs/local-ci.md) for prerequisites, full tests, and logs.

## SQL row identities during development

Framework and bundled example tables use a database-generated signed 64-bit `id`
primary key. PostgreSQL uses `BIGINT GENERATED ALWAYS AS IDENTITY`, MySQL uses
`BIGINT AUTO_INCREMENT`, and SQLite uses `INTEGER PRIMARY KEY AUTOINCREMENT`.
Public UUIDs and opaque record identifiers remain unique secondary identifiers
(`public_id`); derived hashes use named lookup columns. Internal relationships
use numeric foreign keys. Standalone authorization subjects and notification
recipients remain external strings. Public Go fields, routes, and JSON IDs keep
their existing meaning. Notification pagination still orders by public delivery ID.

These initial schemas replace the development schemas; no backfill is provided.
Before using them with an existing development database, deliberately reset or
recreate that disposable database and reapply migrations and seeders. Back up any
needed data first. Startup does not automatically erase or convert existing data.
Generated IDs increase for successful sequential inserts, but need not be gapless
or reflect transaction commit order. Upserts retain the existing numeric identity.
