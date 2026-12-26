package sqlqueue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

const messagesTable = "hypercube_queue_messages"

// Dialect identifies a SQL implementation supported by this driver.
type Dialect string

const (
	// PostgreSQL selects PostgreSQL-compatible statements. PostgreSQL 9.5 or
	// newer is required for SKIP LOCKED.
	PostgreSQL Dialect = "postgres"

	// MySQL selects MySQL-compatible statements. MySQL 8.0 or newer with InnoDB
	// is required for SKIP LOCKED and transactional row locking.
	MySQL Dialect = "mysql"

	// SQLite selects SQLite-compatible statements. SQLite 3.35 or newer is
	// required for UPDATE RETURNING.
	SQLite Dialect = "sqlite"
)

var (
	// ErrNilDatabase is returned by New when db is nil.
	ErrNilDatabase = errors.New("sql queue: database is required")

	// ErrUnsupportedDialect is returned by New when dialect is not supported.
	ErrUnsupportedDialect = errors.New("sql queue: unsupported dialect")
)

func (d Dialect) validate() error {
	switch d {
	case PostgreSQL, MySQL, SQLite:
		return nil
	default:
		return fmt.Errorf("%w %q", ErrUnsupportedDialect, d)
	}
}

func (d Dialect) bind(query string) string {
	if d != PostgreSQL {
		return query
	}

	var builder strings.Builder
	builder.Grow(len(query) + 16)
	parameter := 1
	for _, char := range query {
		if char == '?' {
			fmt.Fprintf(&builder, "$%d", parameter)
			parameter++
			continue
		}
		builder.WriteRune(char)
	}
	return builder.String()
}

func (d Dialect) nowMicros() string {
	switch d {
	case PostgreSQL:
		return "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000 AS BIGINT)"
	case MySQL:
		// CURRENT_TIMESTAMP uses the session time zone, and UNIX_TIMESTAMP
		// interprets it in that same zone. Passing UTC_TIMESTAMP to
		// UNIX_TIMESTAMP would apply a non-UTC session offset twice.
		return "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) * 1000000 AS SIGNED)"
	case SQLite:
		return "CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)"
	default:
		panic("unsupported SQL queue dialect")
	}
}

func (d Dialect) migrationStatements() []string {
	switch d {
	case PostgreSQL:
		return []string{
			`CREATE TABLE IF NOT EXISTS hypercube_queue_messages (
				storage_scope CHAR(64) NOT NULL,
				message_key CHAR(64) NOT NULL,
				queue_key CHAR(64) NOT NULL,
				message_id BYTEA NOT NULL,
				queue_name BYTEA NOT NULL,
				job_namespace BYTEA NOT NULL,
				job_name BYTEA NOT NULL,
				payload_encoding INTEGER NOT NULL DEFAULT 0,
				payload BYTEA NULL,
				payload_present SMALLINT NOT NULL,
				extra BYTEA NULL,
				extra_present SMALLINT NOT NULL,
				visibility_timeout_ns BIGINT NOT NULL,
				delay_ns BIGINT NOT NULL,
				attempt BIGINT NOT NULL,
				state SMALLINT NOT NULL,
				available_at_us BIGINT NULL,
				visibility_deadline_us BIGINT NULL,
				delivery_token VARCHAR(64) NULL,
				enqueue_token VARCHAR(64) NOT NULL,
				state_changed_at_us BIGINT NOT NULL,
				PRIMARY KEY (storage_scope, message_key)
			)`,
			`CREATE INDEX IF NOT EXISTS hypercube_queue_pending_idx
				ON hypercube_queue_messages (storage_scope, queue_key, state, available_at_us)`,
			`CREATE INDEX IF NOT EXISTS hypercube_queue_inflight_idx
				ON hypercube_queue_messages (storage_scope, queue_key, state, visibility_deadline_us)`,
			`CREATE INDEX IF NOT EXISTS hypercube_queue_state_idx
				ON hypercube_queue_messages (storage_scope, queue_key, state, state_changed_at_us)`,
		}
	case MySQL:
		return []string{
			`CREATE TABLE IF NOT EXISTS hypercube_queue_messages (
				storage_scope CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				message_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				queue_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				message_id LONGBLOB NOT NULL,
				queue_name LONGBLOB NOT NULL,
				job_namespace LONGBLOB NOT NULL,
				job_name LONGBLOB NOT NULL,
				payload_encoding INTEGER NOT NULL DEFAULT 0,
				payload LONGBLOB NULL,
				payload_present SMALLINT NOT NULL,
				extra LONGBLOB NULL,
				extra_present SMALLINT NOT NULL,
				visibility_timeout_ns BIGINT NOT NULL,
				delay_ns BIGINT NOT NULL,
				attempt BIGINT NOT NULL,
				state SMALLINT NOT NULL,
				available_at_us BIGINT NULL,
				visibility_deadline_us BIGINT NULL,
				delivery_token VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
				enqueue_token VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				state_changed_at_us BIGINT NOT NULL,
				PRIMARY KEY (storage_scope, message_key),
				INDEX hypercube_queue_pending_idx (storage_scope, queue_key, state, available_at_us),
				INDEX hypercube_queue_inflight_idx (storage_scope, queue_key, state, visibility_deadline_us),
				INDEX hypercube_queue_state_idx (storage_scope, queue_key, state, state_changed_at_us)
			) ENGINE=InnoDB`,
		}
	case SQLite:
		return []string{
			`CREATE TABLE IF NOT EXISTS hypercube_queue_messages (
				storage_scope TEXT NOT NULL,
				message_key TEXT NOT NULL,
				queue_key TEXT NOT NULL,
				message_id BLOB NOT NULL,
				queue_name BLOB NOT NULL,
				job_namespace BLOB NOT NULL,
				job_name BLOB NOT NULL,
				payload_encoding INTEGER NOT NULL DEFAULT 0,
				payload BLOB NULL,
				payload_present INTEGER NOT NULL,
				extra BLOB NULL,
				extra_present INTEGER NOT NULL,
				visibility_timeout_ns INTEGER NOT NULL,
				delay_ns INTEGER NOT NULL,
				attempt INTEGER NOT NULL,
				state INTEGER NOT NULL,
				available_at_us INTEGER NULL,
				visibility_deadline_us INTEGER NULL,
				delivery_token TEXT NULL,
				enqueue_token TEXT NOT NULL,
				state_changed_at_us INTEGER NOT NULL,
				PRIMARY KEY (storage_scope, message_key)
			)`,
			`CREATE INDEX IF NOT EXISTS hypercube_queue_pending_idx
				ON hypercube_queue_messages (storage_scope, queue_key, state, available_at_us)`,
			`CREATE INDEX IF NOT EXISTS hypercube_queue_inflight_idx
				ON hypercube_queue_messages (storage_scope, queue_key, state, visibility_deadline_us)`,
			`CREATE INDEX IF NOT EXISTS hypercube_queue_state_idx
				ON hypercube_queue_messages (storage_scope, queue_key, state, state_changed_at_us)`,
		}
	default:
		panic("unsupported SQL queue dialect")
	}
}

// Migrate creates the queue table and its indexes if they do not already
// exist. It is safe to call repeatedly. Applications should run it during
// deployment or startup before producers and workers begin using the queue.
func (q *Queue) Migrate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, statement := range q.dialect.migrationStatements() {
		if _, err := q.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("sql queue: migrate schema: %w", err)
		}
	}
	return nil
}

func rollback(tx *sql.Tx) {
	_ = tx.Rollback()
}
