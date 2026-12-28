// Package sqlqueue implements the Hypercube queue contract using database/sql.
// It supports PostgreSQL, MySQL, and SQLite through explicit dialect selection.
package sqlqueue

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/go-hypercube/go-hypercube/database"

	"github.com/go-hypercube/go-hypercube/queue"
)

const (
	// DefaultStorageNamespace isolates the driver's rows and logical message IDs.
	DefaultStorageNamespace = "hypercube:queue"

	// DefaultPollingTimeout is how long an empty Pop waits before returning
	// queue.ErrEmpty.
	DefaultPollingTimeout = time.Second

	// DefaultPollingInterval is the delay between database checks during an
	// otherwise empty Pop.
	DefaultPollingInterval = 25 * time.Millisecond

	// DefaultVisibilityTimeout is the lease used when a message has a zero
	// VisibilityTimeout.
	DefaultVisibilityTimeout = 30 * time.Second

	statePending  = 0
	stateInFlight = 1
	stateDead     = 2

	popBatchSize     = 256
	redriveBatchSize = 256
)

// Option configures a Queue.
type Option func(*Queue)

// WithStorageNamespace configures the isolation scope stored with every row.
// Queue instances that use the same database and namespace share messages,
// global message IDs, and delivery leases.
func WithStorageNamespace(namespace string) Option {
	return func(q *Queue) { q.storageNamespace = namespace }
}

// WithPollingTimeout configures how long Pop waits for a visible message. A
// non-positive value performs one database check before returning ErrEmpty.
func WithPollingTimeout(timeout time.Duration) Option {
	return func(q *Queue) { q.pollingTimeout = timeout }
}

// WithPollingInterval configures the interval between empty Pop checks.
// Non-positive values are ignored.
func WithPollingInterval(interval time.Duration) Option {
	return func(q *Queue) {
		if interval > 0 {
			q.pollingInterval = interval
		}
	}
}

// WithDefaultVisibilityTimeout configures the lease applied to messages whose
// VisibilityTimeout is zero. Non-positive values are ignored.
func WithDefaultVisibilityTimeout(timeout time.Duration) Option {
	return func(q *Queue) {
		if timeout > 0 {
			q.defaultVisibilityTimeout = timeout
		}
	}
}

// Queue is a durable queue backed by a caller-owned *sql.DB. It is safe for
// concurrent use. Construct it with New and run Migrate before first use.
type Queue struct {
	db      *sql.DB
	dialect database.Dialect

	storageNamespace         string
	storageScope             string
	pollingTimeout           time.Duration
	pollingInterval          time.Duration
	defaultVisibilityTimeout time.Duration
}

// SQLQueue is an alias for callers that prefer an explicit driver type name.
type SQLQueue = Queue

var (
	_ queue.Queue              = (*Queue)(nil)
	_ queue.VisibilityExtender = (*Queue)(nil)
	_ queue.RedriveProvider    = (*Queue)(nil)
	_ queue.StatsProvider      = (*Queue)(nil)
)

// New creates a SQL queue without contacting the database. The caller retains
// ownership of db and must close it after all queue operations have stopped.
func New(db *sql.DB, dialect database.Dialect, options ...Option) (*Queue, error) {
	if db == nil {
		return nil, fmt.Errorf("hypercube-queue-sql: %w", database.ErrDatabaseRequired)
	}
	if err := dialect.Validate(); err != nil {
		return nil, fmt.Errorf("sql queue: dialect: %w", err)
	}

	q := &Queue{
		db:                       db,
		dialect:                  dialect,
		storageNamespace:         DefaultStorageNamespace,
		pollingTimeout:           DefaultPollingTimeout,
		pollingInterval:          DefaultPollingInterval,
		defaultVisibilityTimeout: DefaultVisibilityTimeout,
	}
	for _, option := range options {
		if option != nil {
			option(q)
		}
	}
	q.storageScope = hashKey(q.storageNamespace)
	return q, nil
}

// Push snapshots and enqueues messages in their respective named queues.
func (q *Queue) Push(ctx context.Context, msgs ...*queue.Message) error {
	return q.batch(ctx, msgs, func(msg *queue.Message) error {
		if msg.ID == "" {
			msg.ID = rand.Text()
		}
		return q.insert(ctx, msg)
	})
}

// Pop polls until it atomically leases at least one visible message, the
// polling timeout expires, or ctx ends.
func (q *Queue) Pop(ctx context.Context, queueName string, maxMessages int) ([]*queue.Message, error) {
	if maxMessages <= 0 {
		return nil, queue.ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	deadline := time.Now().Add(q.pollingTimeout)
	limit := min(maxMessages, popBatchSize)
	for {
		messages, err := q.claim(ctx, queueName, limit)
		if err != nil {
			return nil, err
		}
		if len(messages) > 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return messages, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		wait := min(q.pollingInterval, time.Until(deadline))
		if wait <= 0 {
			return nil, queue.ErrEmpty
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			stopTimer(timer)
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// Ack permanently removes current in-flight deliveries.
func (q *Queue) Ack(ctx context.Context, msgs ...*queue.Message) error {
	return q.settle(ctx, settlementAck, msgs)
}

// Retry snapshots caller-controlled fields and returns current deliveries to
// pending state. The driver never imposes an attempt limit.
func (q *Queue) Retry(ctx context.Context, msgs ...*queue.Message) error {
	return q.settle(ctx, settlementRetry, msgs)
}

// DeadLetter snapshots caller-controlled fields and moves current deliveries
// into retained dead state.
func (q *Queue) DeadLetter(ctx context.Context, msgs ...*queue.Message) error {
	return q.settle(ctx, settlementDeadLetter, msgs)
}

// ExtendVisibility replaces a current delivery's deadline with a duration
// measured from database server time.
func (q *Queue) ExtendVisibility(ctx context.Context, extension time.Duration, msg *queue.Message) error {
	if extension <= 0 || msg == nil {
		return queue.ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	token, ok := q.token(msg)
	if !ok {
		return queue.ErrNotFound
	}

	now := q.dialect.NowMicros()
	query := fmt.Sprintf(`UPDATE %s
		SET visibility_deadline_us = %s + ?,
			state_changed_at_us = CASE WHEN state_changed_at_us >= %s
				THEN state_changed_at_us + 1 ELSE %s END
		WHERE storage_scope = ? AND message_key = ? AND message_id = ?
			AND queue_key = ? AND queue_name = ? AND state = %d
			AND delivery_token = ? AND visibility_deadline_us > %s`,
		messagesTable, now, now, now, stateInFlight, now)
	result, err := q.db.ExecContext(ctx, q.dialect.Bind(query),
		durationMicros(extension),
		q.storageScope,
		hashKey(msg.ID),
		[]byte(msg.ID),
		hashKey(msg.QueueName),
		[]byte(msg.QueueName),
		token,
	)
	if err != nil {
		return fmt.Errorf("sql queue: extend visibility: %w", err)
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sql queue: extend visibility rows affected: %w", err)
	}
	if updated != 1 {
		return queue.ErrNotFound
	}
	return nil
}

// Redrive moves up to count dead letters back to immediately eligible pending
// state. It resets Attempt, Delay, and delivery state.
func (q *Queue) Redrive(ctx context.Context, queueName string, count int) (int, error) {
	if count <= 0 {
		return 0, queue.ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	completed := 0
	for completed < count {
		limit := min(count-completed, redriveBatchSize)
		n, err := q.redriveChunk(ctx, queueName, limit)
		completed += n
		if err != nil {
			return completed, err
		}
		if n < limit {
			break
		}
	}
	return completed, nil
}

// Queues returns sorted names for queues retaining at least one active or dead
// message in this storage namespace.
func (q *Queue) Queues(ctx context.Context) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	query := fmt.Sprintf(`SELECT DISTINCT queue_name FROM %s WHERE storage_scope = ?`, messagesTable)
	rows, err := q.db.QueryContext(ctx, q.dialect.Bind(query), q.storageScope)
	if err != nil {
		return nil, fmt.Errorf("sql queue: list queues: %w", err)
	}
	defer rows.Close()

	names := make([]string, 0)
	for rows.Next() {
		var name []byte
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("sql queue: scan queue name: %w", err)
		}
		names = append(names, string(name))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sql queue: list queues rows: %w", err)
	}
	sort.Strings(names)
	return names, nil
}

// Stats returns a database snapshot of the named queue. Expired leases count
// as ready rather than in flight.
func (q *Queue) Stats(ctx context.Context, queueName string) (queue.QueueStats, error) {
	if err := ctx.Err(); err != nil {
		return queue.QueueStats{}, err
	}
	now := q.dialect.NowMicros()
	query := fmt.Sprintf(`SELECT
		COALESCE(SUM(CASE WHEN (state = %d AND available_at_us <= %s)
			OR (state = %d AND visibility_deadline_us <= %s) THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN state = %d AND available_at_us > %s THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN state = %d AND visibility_deadline_us > %s THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN state = %d THEN 1 ELSE 0 END), 0)
		FROM %s WHERE storage_scope = ? AND queue_key = ? AND queue_name = ?`,
		statePending, now,
		stateInFlight, now,
		statePending, now,
		stateInFlight, now,
		stateDead,
		messagesTable)

	stats := queue.QueueStats{Name: queueName}
	err := q.db.QueryRowContext(ctx, q.dialect.Bind(query),
		q.storageScope,
		hashKey(queueName),
		[]byte(queueName),
	).Scan(&stats.Ready, &stats.Delayed, &stats.InFlight, &stats.Dead)
	if err != nil {
		return queue.QueueStats{}, fmt.Errorf("sql queue: queue stats: %w", err)
	}
	return stats, nil
}

func (q *Queue) insert(ctx context.Context, msg *queue.Message) error {
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sql queue: begin Push transaction: %w", err)
	}
	defer rollback(tx)

	payload, payloadPresent := nullableBytes(msg.Payload)
	extra, extraPresent := nullableBytes(msg.Extra)
	enqueueToken := rand.Text()
	now := q.dialect.NowMicros()
	conflictClause := " ON CONFLICT (storage_scope, message_key) DO NOTHING"
	switch q.dialect {
	case database.Postgres:
		// Unlike DO NOTHING, a no-op DO UPDATE retains a lock on the conflicting
		// row until verification. If a concurrent transaction deletes that row,
		// PostgreSQL retries the insert instead of leaving a SELECT-after-conflict
		// race.
		conflictClause = " ON CONFLICT (storage_scope, message_key) DO UPDATE SET enqueue_token = hypercube_queue_messages.enqueue_token"
	case database.MySQL:
		// A no-op update avoids a driver-specific duplicate-key error while
		// preserving every field of the retained message. The immutable enqueue
		// token below distinguishes this insert from the conflicting row without
		// relying on MySQL's connection-dependent RowsAffected behavior.
		conflictClause = " ON DUPLICATE KEY UPDATE enqueue_token = hypercube_queue_messages.enqueue_token"
	}
	query := fmt.Sprintf(`INSERT INTO %s (
		storage_scope, message_key, queue_key, message_id, queue_name,
		job_namespace, job_name, payload_encoding, payload, payload_present, extra, extra_present,
		visibility_timeout_ns, delay_ns, attempt, state, available_at_us,
		visibility_deadline_us, delivery_token, enqueue_token, state_changed_at_us
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, %s + ?, ?, ?, ?, %s)%s`,
		messagesTable, now, now, conflictClause)
	if _, err := tx.ExecContext(ctx, q.dialect.Bind(query),
		q.storageScope,
		hashKey(msg.ID),
		hashKey(msg.QueueName),
		[]byte(msg.ID),
		[]byte(msg.QueueName),
		[]byte(msg.Namespace),
		[]byte(msg.JobName),
		int(msg.PayloadEncoding),
		payload,
		payloadPresent,
		extra,
		extraPresent,
		int64(msg.VisibilityTimeout),
		int64(msg.Delay),
		0,
		statePending,
		durationMicros(msg.Delay),
		nil,
		nil,
		enqueueToken,
	); err != nil {
		return fmt.Errorf("sql queue: insert message %q: %w", msg.ID, err)
	}

	lockClause := " FOR UPDATE"
	if q.dialect == database.SQLite {
		lockClause = ""
	}
	outcomeQuery := fmt.Sprintf(`SELECT message_id, enqueue_token FROM %s
		WHERE storage_scope = ? AND message_key = ?%s`, messagesTable, lockClause)
	var (
		storedID    []byte
		storedToken string
	)
	if err := tx.QueryRowContext(ctx, q.dialect.Bind(outcomeQuery),
		q.storageScope,
		hashKey(msg.ID),
	).Scan(&storedID, &storedToken); err != nil {
		return fmt.Errorf("sql queue: verify inserted message %q: %w", msg.ID, err)
	}
	if string(storedID) != msg.ID {
		return errors.New("sql queue: SHA-256 message ID collision")
	}
	if storedToken != enqueueToken {
		return queue.ErrAlreadyExists
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sql queue: commit Push transaction: %w", err)
	}
	return nil
}

func (q *Queue) claim(ctx context.Context, queueName string, maxMessages int) ([]*queue.Message, error) {
	if q.dialect == database.SQLite {
		return q.claimSQLite(ctx, queueName, maxMessages)
	}
	return q.claimLocked(ctx, queueName, maxMessages)
}

func (q *Queue) claimLocked(ctx context.Context, queueName string, maxMessages int) ([]*queue.Message, error) {
	tx, err := q.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("sql queue: begin Pop transaction: %w", err)
	}
	defer rollback(tx)

	now := q.dialect.NowMicros()
	query := fmt.Sprintf(`SELECT %s FROM %s
		WHERE storage_scope = ? AND queue_key = ? AND queue_name = ?
			AND ((state = %d AND available_at_us <= %s)
				OR (state = %d AND visibility_deadline_us <= %s))
		ORDER BY CASE WHEN state = %d THEN available_at_us ELSE visibility_deadline_us END,
			state_changed_at_us, message_key
		LIMIT ? FOR UPDATE SKIP LOCKED`,
		recordColumns, messagesTable,
		statePending, now,
		stateInFlight, now,
		statePending)
	rows, err := tx.QueryContext(ctx, q.dialect.Bind(query),
		q.storageScope,
		hashKey(queueName),
		[]byte(queueName),
		maxMessages,
	)
	if err != nil {
		return nil, fmt.Errorf("sql queue: select visible messages: %w", err)
	}

	records := make([]storedRecord, 0, maxMessages)
	for rows.Next() {
		record, scanErr := scanRecord(rows)
		if scanErr != nil {
			rows.Close()
			return nil, fmt.Errorf("sql queue: scan visible message: %w", scanErr)
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("sql queue: visible message rows: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("sql queue: close visible message rows: %w", err)
	}
	if len(records) == 0 {
		return nil, nil
	}

	messages := make([]*queue.Message, 0, len(records))
	for index := range records {
		record := &records[index]
		if record.message.Attempt == int(^uint(0)>>1) {
			return nil, fmt.Errorf("sql queue: message %q attempt exceeds the Go int range", record.message.ID)
		}
		token := rand.Text()
		visibility := record.message.VisibilityTimeout
		if visibility == 0 {
			visibility = q.defaultVisibilityTimeout
		}
		update := fmt.Sprintf(`UPDATE %s SET
			state = %d, attempt = attempt + 1, delay_ns = 0, available_at_us = NULL,
			visibility_deadline_us = %s + ?, delivery_token = ?, state_changed_at_us = %s
			WHERE storage_scope = ? AND message_key = ?`,
			messagesTable, stateInFlight, now, now)
		result, updateErr := tx.ExecContext(ctx, q.dialect.Bind(update),
			durationMicros(visibility),
			token,
			q.storageScope,
			record.messageKey,
		)
		if updateErr != nil {
			return nil, fmt.Errorf("sql queue: lease message: %w", updateErr)
		}
		updated, rowsErr := result.RowsAffected()
		if rowsErr != nil {
			return nil, fmt.Errorf("sql queue: lease rows affected: %w", rowsErr)
		}
		if updated != 1 {
			return nil, fmt.Errorf("sql queue: locked message disappeared before lease")
		}
		messages = append(messages, record.lockedDelivery(q.storageScope, token))
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("sql queue: commit Pop transaction: %w", err)
	}
	return messages, nil
}

func (q *Queue) claimSQLite(ctx context.Context, queueName string, maxMessages int) ([]*queue.Message, error) {
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("sql queue: begin Pop transaction: %w", err)
	}
	defer rollback(tx)

	now := q.dialect.NowMicros()
	visibilityMicros := `CASE
		WHEN visibility_timeout_ns = 0 THEN ?
		WHEN visibility_timeout_ns > 0 THEN visibility_timeout_ns / 1000
			+ CASE WHEN visibility_timeout_ns % 1000 = 0 THEN 0 ELSE 1 END
		ELSE visibility_timeout_ns / 1000
	END`
	messages := make([]*queue.Message, 0, maxMessages)
	claimedKeys := make([]string, 0, maxMessages)
	for range maxMessages {
		exclusion := ""
		if len(claimedKeys) > 0 {
			exclusion = " AND message_key NOT IN (" + strings.TrimSuffix(strings.Repeat("?,", len(claimedKeys)), ",") + ")"
		}
		query := fmt.Sprintf(`UPDATE %s SET
			state = %d, attempt = attempt + 1, delay_ns = 0, available_at_us = NULL,
			visibility_deadline_us = %s + %s, delivery_token = ?, state_changed_at_us = %s
			WHERE storage_scope = ? AND message_key = (
				SELECT message_key FROM %s
				WHERE storage_scope = ? AND queue_key = ? AND queue_name = ?
					AND ((state = %d AND available_at_us <= %s)
						OR (state = %d AND visibility_deadline_us <= %s))%s
				ORDER BY CASE WHEN state = %d THEN available_at_us ELSE visibility_deadline_us END,
					state_changed_at_us, message_key
				LIMIT 1
			)
			RETURNING %s`,
			messagesTable, stateInFlight, now, visibilityMicros, now,
			messagesTable,
			statePending, now,
			stateInFlight, now,
			exclusion,
			statePending,
			recordColumns)
		token := rand.Text()
		args := []any{
			durationMicros(q.defaultVisibilityTimeout),
			token,
			q.storageScope,
			q.storageScope,
			hashKey(queueName),
			[]byte(queueName),
		}
		for _, key := range claimedKeys {
			args = append(args, key)
		}
		record, scanErr := scanRecord(tx.QueryRowContext(ctx, query, args...))
		if errors.Is(scanErr, sql.ErrNoRows) {
			break
		}
		if scanErr != nil {
			return nil, fmt.Errorf("sql queue: claim SQLite message: %w", scanErr)
		}
		messages = append(messages, record.claimedDelivery(q.storageScope, token))
		claimedKeys = append(claimedKeys, record.messageKey)
	}
	if len(messages) == 0 {
		return nil, nil
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("sql queue: commit Pop transaction: %w", err)
	}
	return messages, nil
}

type settlement uint8

const (
	settlementAck settlement = iota
	settlementRetry
	settlementDeadLetter
)

func (q *Queue) settle(ctx context.Context, operation settlement, msgs []*queue.Message) error {
	return q.batch(ctx, msgs, func(msg *queue.Message) error {
		token, ok := q.token(msg)
		if !ok {
			return queue.ErrNotFound
		}
		return q.settleOne(ctx, operation, msg, token)
	})
}

func (q *Queue) settleOne(ctx context.Context, operation settlement, msg *queue.Message, token string) error {
	now := q.dialect.NowMicros()
	identityArgs := []any{
		q.storageScope,
		hashKey(msg.ID),
		[]byte(msg.ID),
		hashKey(msg.QueueName),
		[]byte(msg.QueueName),
		token,
	}

	var (
		query string
		args  []any
	)
	switch operation {
	case settlementAck:
		query = fmt.Sprintf(`DELETE FROM %s
			WHERE storage_scope = ? AND message_key = ? AND message_id = ?
				AND queue_key = ? AND queue_name = ? AND state = %d
				AND delivery_token = ? AND visibility_deadline_us > %s`,
			messagesTable, stateInFlight, now)
		args = identityArgs
	case settlementRetry:
		payload, payloadPresent := nullableBytes(msg.Payload)
		extra, extraPresent := nullableBytes(msg.Extra)
		query = fmt.Sprintf(`UPDATE %s SET
			payload = ?, payload_present = ?, extra = ?, extra_present = ?, delay_ns = ?,
			state = %d, available_at_us = %s + ?, visibility_deadline_us = NULL,
			delivery_token = NULL, state_changed_at_us = %s
			WHERE storage_scope = ? AND message_key = ? AND message_id = ?
				AND queue_key = ? AND queue_name = ? AND state = %d
				AND delivery_token = ? AND visibility_deadline_us > %s`,
			messagesTable, statePending, now, now, stateInFlight, now)
		args = append([]any{
			payload,
			payloadPresent,
			extra,
			extraPresent,
			int64(msg.Delay),
			durationMicros(msg.Delay),
		}, identityArgs...)
	case settlementDeadLetter:
		payload, payloadPresent := nullableBytes(msg.Payload)
		extra, extraPresent := nullableBytes(msg.Extra)
		query = fmt.Sprintf(`UPDATE %s SET
			payload = ?, payload_present = ?, extra = ?, extra_present = ?, delay_ns = ?,
			state = %d, available_at_us = NULL, visibility_deadline_us = NULL,
			delivery_token = NULL, state_changed_at_us = %s
			WHERE storage_scope = ? AND message_key = ? AND message_id = ?
				AND queue_key = ? AND queue_name = ? AND state = %d
				AND delivery_token = ? AND visibility_deadline_us > %s`,
			messagesTable, stateDead, now, stateInFlight, now)
		args = append([]any{
			payload,
			payloadPresent,
			extra,
			extraPresent,
			int64(msg.Delay),
		}, identityArgs...)
	default:
		panic("unsupported SQL queue settlement")
	}

	result, err := q.db.ExecContext(ctx, q.dialect.Bind(query), args...)
	if err != nil {
		return fmt.Errorf("sql queue: settle message %q: %w", msg.ID, err)
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sql queue: settlement rows affected: %w", err)
	}
	if updated != 1 {
		return queue.ErrNotFound
	}
	return nil
}

func (q *Queue) redriveChunk(ctx context.Context, queueName string, limit int) (int, error) {
	if q.dialect == database.SQLite {
		return q.redriveSQLiteChunk(ctx, queueName, limit)
	}
	return q.redriveLockedChunk(ctx, queueName, limit)
}

func (q *Queue) redriveLockedChunk(ctx context.Context, queueName string, limit int) (int, error) {
	tx, err := q.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("sql queue: begin Redrive transaction: %w", err)
	}
	defer rollback(tx)

	selectQuery := fmt.Sprintf(`SELECT message_key FROM %s
		WHERE storage_scope = ? AND queue_key = ? AND queue_name = ? AND state = %d
		ORDER BY state_changed_at_us, message_key
		LIMIT ? FOR UPDATE SKIP LOCKED`, messagesTable, stateDead)
	rows, err := tx.QueryContext(ctx, q.dialect.Bind(selectQuery),
		q.storageScope,
		hashKey(queueName),
		[]byte(queueName),
		limit,
	)
	if err != nil {
		return 0, fmt.Errorf("sql queue: select dead letters: %w", err)
	}

	keys := make([]string, 0, limit)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			rows.Close()
			return 0, fmt.Errorf("sql queue: scan dead letter: %w", err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("sql queue: dead-letter rows: %w", err)
	}
	if err := rows.Close(); err != nil {
		return 0, fmt.Errorf("sql queue: close dead-letter rows: %w", err)
	}
	if len(keys) == 0 {
		return 0, nil
	}

	now := q.dialect.NowMicros()
	update := fmt.Sprintf(`UPDATE %s SET
		state = %d, attempt = 0, delay_ns = 0, available_at_us = %s,
		visibility_deadline_us = NULL, delivery_token = NULL, state_changed_at_us = %s
		WHERE storage_scope = ? AND message_key = ? AND state = %d`,
		messagesTable, statePending, now, now, stateDead)
	for _, key := range keys {
		result, updateErr := tx.ExecContext(ctx, q.dialect.Bind(update), q.storageScope, key)
		if updateErr != nil {
			return 0, fmt.Errorf("sql queue: redrive message: %w", updateErr)
		}
		updated, rowsErr := result.RowsAffected()
		if rowsErr != nil {
			return 0, fmt.Errorf("sql queue: redrive rows affected: %w", rowsErr)
		}
		if updated != 1 {
			return 0, fmt.Errorf("sql queue: locked dead letter disappeared before redrive")
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("sql queue: commit Redrive transaction: %w", err)
	}
	return len(keys), nil
}

func (q *Queue) redriveSQLiteChunk(ctx context.Context, queueName string, limit int) (int, error) {
	now := q.dialect.NowMicros()
	query := fmt.Sprintf(`UPDATE %s SET
		state = %d, attempt = 0, delay_ns = 0, available_at_us = %s,
		visibility_deadline_us = NULL, delivery_token = NULL, state_changed_at_us = %s
		WHERE storage_scope = ? AND message_key IN (
			SELECT message_key FROM %s
			WHERE storage_scope = ? AND queue_key = ? AND queue_name = ? AND state = %d
			ORDER BY state_changed_at_us, message_key LIMIT ?
		)`,
		messagesTable, statePending, now, now,
		messagesTable, stateDead)
	result, err := q.db.ExecContext(ctx, query,
		q.storageScope,
		q.storageScope,
		hashKey(queueName),
		[]byte(queueName),
		limit,
	)
	if err != nil {
		return 0, fmt.Errorf("sql queue: redrive SQLite messages: %w", err)
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("sql queue: redrive SQLite rows affected: %w", err)
	}
	return int(updated), nil
}

func (q *Queue) token(msg *queue.Message) (string, bool) {
	token, ok := msg.DriverData.(deliveryToken)
	if !ok || token.Scope != q.storageScope || token.Value == "" {
		return "", false
	}
	return token.Value, true
}

func (q *Queue) batch(
	ctx context.Context,
	msgs []*queue.Message,
	operation func(*queue.Message) error,
) error {
	if len(msgs) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	failed := make([]queue.ItemError, 0)
	for index, msg := range msgs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if msg == nil {
			failed = append(failed, queue.ItemError{
				Index: index,
				Msg:   nil,
				Err:   queue.ErrInvalidArgument,
			})
			continue
		}

		err := operation(msg)
		if err == nil {
			continue
		}
		if contextErr := operationContextError(ctx, err); contextErr != nil {
			return contextErr
		}
		failed = append(failed, queue.ItemError{
			Index: index,
			Msg:   msg,
			Err:   err,
		})
	}
	if len(failed) == 0 {
		return nil
	}
	return &queue.BatchError{Failed: failed}
}

func operationContextError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}

func durationMicros(duration time.Duration) int64 {
	nanoseconds := int64(duration)
	microseconds := nanoseconds / int64(time.Microsecond)
	if nanoseconds > 0 && nanoseconds%int64(time.Microsecond) != 0 {
		microseconds++
	}
	return microseconds
}

func hashKey(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}

func stopTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}
