package sqlqueue_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"

	"github.com/go-hypercube/go-hypercube/queue"
	sqlqueue "github.com/go-hypercube/hypercube-queue-sql"
	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
)

func TestQueueImplementsAllContractsAndMigratesIdempotently(t *testing.T) {
	require.ErrorIs(t, newQueue(t, nil, database.SQLite), database.ErrDatabaseRequired)

	db := openDatabase(t)
	_, err := sqlqueue.New(db, database.Dialect("oracle"))
	require.ErrorIs(t, err, database.ErrUnsupportedDialect)

	q, err := sqlqueue.New(db, database.SQLite)
	require.NoError(t, err)
	var _ queue.Queue = q
	var _ queue.VisibilityExtender = q
	var _ queue.RedriveProvider = q
	var _ queue.StatsProvider = q

	require.NoError(t, q.Migrate(context.Background()))
	require.NoError(t, q.Migrate(context.Background()))

	var table string
	err = db.QueryRowContext(context.Background(), `
		SELECT name FROM sqlite_master
		WHERE type = 'table' AND name = 'hypercube_queue_messages'
	`).Scan(&table)
	require.NoError(t, err)
	require.Equal(t, "hypercube_queue_messages", table)
	assertNumericPrimaryKeys(t, db, database.SQLite, "hypercube_queue_messages")
	// Fresh schemas declare the encoding column with a non-null plaintext default.
	var notNull int
	var defaultValue string
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT "notnull", dflt_value FROM pragma_table_info('hypercube_queue_messages') WHERE name = 'payload_encoding'`).Scan(&notNull, &defaultValue))
	require.Equal(t, 1, notNull)
	require.Equal(t, "0", defaultValue)
}

func TestPushPopOwnershipBatchErrorsAndIDReuse(t *testing.T) {
	q, _ := migratedQueue(t, sqlqueue.WithPollingTimeout(0))
	ctx := context.Background()

	generated := &queue.Message{
		QueueName:  "jobs",
		Namespace:  "app",
		JobName:    "generated",
		Payload:    []byte("payload"),
		Extra:      []byte{},
		Attempt:    99,
		DriverData: "ignored",
	}
	fixed := &queue.Message{
		ID:        "fixed-id",
		QueueName: "jobs",
		JobName:   "fixed",
		Payload:   nil,
		Extra:     []byte("extra"),
	}
	duplicate := &queue.Message{ID: fixed.ID, QueueName: "other"}

	err := q.Push(ctx, generated, nil, fixed, duplicate)
	batchErr := requireBatchError(t, err, 2)
	require.Equal(t, 1, batchErr.Failed[0].Index)
	require.Nil(t, batchErr.Failed[0].Msg)
	require.ErrorIs(t, batchErr.Failed[0].Err, queue.ErrInvalidArgument)
	require.Equal(t, 3, batchErr.Failed[1].Index)
	require.Same(t, duplicate, batchErr.Failed[1].Msg)
	require.ErrorIs(t, batchErr.Failed[1].Err, queue.ErrAlreadyExists)
	require.NotEmpty(t, generated.ID)

	generated.Payload[0] = 'X'
	generated.Extra = append(generated.Extra, 'X')
	fixed.Extra[0] = 'X'

	deliveries, err := q.Pop(ctx, "jobs", 10)
	require.NoError(t, err)
	require.Len(t, deliveries, 2)
	byID := indexByID(deliveries)

	generatedDelivery := byID[generated.ID]
	require.Equal(t, []byte("payload"), generatedDelivery.Payload)
	require.NotNil(t, generatedDelivery.Extra)
	require.Empty(t, generatedDelivery.Extra)
	require.Equal(t, 1, generatedDelivery.Attempt)
	require.Zero(t, generatedDelivery.Delay)
	require.NotNil(t, generatedDelivery.DriverData)
	require.NotEqual(t, "ignored", generatedDelivery.DriverData)

	fixedDelivery := byID[fixed.ID]
	require.Nil(t, fixedDelivery.Payload)
	require.Equal(t, []byte("extra"), fixedDelivery.Extra)

	err = q.Ack(ctx, nil, generatedDelivery, fixedDelivery)
	batchErr = requireBatchError(t, err, 1)
	require.Equal(t, 0, batchErr.Failed[0].Index)
	require.ErrorIs(t, batchErr.Failed[0].Err, queue.ErrInvalidArgument)

	stats, err := q.Stats(ctx, "jobs")
	require.NoError(t, err)
	require.Equal(t, queue.QueueStats{Name: "jobs"}, stats)

	names, err := q.Queues(ctx)
	require.NoError(t, err)
	require.Empty(t, names)

	require.NoError(t, q.Push(ctx, &queue.Message{ID: generated.ID, QueueName: "jobs"}))
}

func TestRetryVisibilityExpiryAndExtension(t *testing.T) {
	q, _ := migratedQueue(t,
		sqlqueue.WithPollingTimeout(500*time.Millisecond),
		sqlqueue.WithPollingInterval(5*time.Millisecond),
	)
	ctx := context.Background()

	msg := &queue.Message{
		ID:                "retry-message",
		QueueName:         "jobs",
		PayloadEncoding:   queue.PayloadEncoding(237),
		Payload:           []byte("before"),
		Extra:             []byte("old"),
		VisibilityTimeout: 80 * time.Millisecond,
	}
	require.NoError(t, q.Push(ctx, msg))
	first := popOne(t, q, ctx, "jobs")
	firstToken := first.DriverData
	first.Payload = []byte("after")
	first.Extra = []byte("new")
	first.Delay = 70 * time.Millisecond
	require.NoError(t, q.Retry(ctx, first))

	stats, err := q.Stats(ctx, "jobs")
	require.NoError(t, err)
	require.Equal(t, int64(1), stats.Delayed)

	shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	messages, err := q.Pop(shortCtx, "jobs", 1)
	require.Nil(t, messages)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	second := popOne(t, q, ctx, "jobs")
	require.Equal(t, 2, second.Attempt)
	require.Zero(t, second.Delay)
	require.Equal(t, []byte("after"), second.Payload)
	require.Equal(t, []byte("new"), second.Extra)
	require.NotEqual(t, firstToken, second.DriverData)

	require.NoError(t, q.ExtendVisibility(ctx, 180*time.Millisecond, second))
	require.ErrorIs(t, q.ExtendVisibility(ctx, 0, second), queue.ErrInvalidArgument)
	require.ErrorIs(t, q.ExtendVisibility(ctx, time.Second, nil), queue.ErrInvalidArgument)

	time.Sleep(100 * time.Millisecond)
	stats, err = q.Stats(ctx, "jobs")
	require.NoError(t, err)
	require.Equal(t, int64(1), stats.InFlight)
	require.Zero(t, stats.Ready)

	require.Eventually(t, func() bool {
		current, statsErr := q.Stats(ctx, "jobs")
		return statsErr == nil && current.Ready == 1 && current.InFlight == 0
	}, time.Second, 5*time.Millisecond)

	require.ErrorIs(t, q.ExtendVisibility(ctx, time.Second, second), queue.ErrNotFound)
	batchErr := requireBatchError(t, q.Ack(ctx, second), 1)
	require.ErrorIs(t, batchErr.Failed[0].Err, queue.ErrNotFound)

	third := popOne(t, q, ctx, "jobs")
	require.Equal(t, 3, third.Attempt)
	require.NotEqual(t, second.DriverData, third.DriverData)
	require.NoError(t, q.Ack(ctx, third))
}

func TestDeadLetterRedriveStatsAndOpaqueNames(t *testing.T) {
	q, _ := migratedQueue(t, sqlqueue.WithPollingTimeout(0))
	ctx := context.Background()
	queueName := string([]byte{'q', 0, 0xff})

	deadCandidate := &queue.Message{
		ID:                string([]byte{'i', 0, 0xfe}),
		QueueName:         queueName,
		Namespace:         string([]byte{'n', 0xff}),
		JobName:           string([]byte{'j', 0}),
		Payload:           []byte{0, 1, 0xff},
		Extra:             []byte("before"),
		VisibilityTimeout: time.Minute,
	}
	delayed := &queue.Message{ID: "delayed", QueueName: queueName, Delay: time.Hour}
	other := &queue.Message{ID: "other", QueueName: "other"}
	require.NoError(t, q.Push(ctx, deadCandidate, delayed, other))

	stats, err := q.Stats(ctx, queueName)
	require.NoError(t, err)
	require.Equal(t, queue.QueueStats{Name: queueName, Ready: 1, Delayed: 1}, stats)

	names, err := q.Queues(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"other", queueName}, names)

	delivery := popOne(t, q, ctx, queueName)
	oldToken := delivery.DriverData
	delivery.Payload = []byte("updated")
	delivery.Extra = []byte("failure")
	delivery.Delay = time.Hour
	require.NoError(t, q.DeadLetter(ctx, delivery))

	stats, err = q.Stats(ctx, queueName)
	require.NoError(t, err)
	require.Equal(t, int64(1), stats.Delayed)
	require.Equal(t, int64(1), stats.Dead)

	duplicate := &queue.Message{ID: deadCandidate.ID, QueueName: "duplicate"}
	batchErr := requireBatchError(t, q.Push(ctx, duplicate), 1)
	require.ErrorIs(t, batchErr.Failed[0].Err, queue.ErrAlreadyExists)

	n, err := q.Redrive(ctx, queueName, 0)
	require.Zero(t, n)
	require.ErrorIs(t, err, queue.ErrInvalidArgument)
	n, err = q.Redrive(ctx, "unknown", 5)
	require.NoError(t, err)
	require.Zero(t, n)
	n, err = q.Redrive(ctx, queueName, 1)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	redriven := popOne(t, q, ctx, queueName)
	require.Equal(t, deadCandidate.ID, redriven.ID)
	require.Equal(t, deadCandidate.Namespace, redriven.Namespace)
	require.Equal(t, deadCandidate.JobName, redriven.JobName)
	require.Equal(t, []byte("updated"), redriven.Payload)
	require.Equal(t, []byte("failure"), redriven.Extra)
	require.Equal(t, 1, redriven.Attempt)
	require.Zero(t, redriven.Delay)
	require.Equal(t, time.Minute, redriven.VisibilityTimeout)
	require.NotEqual(t, oldToken, redriven.DriverData)
	require.NoError(t, q.Ack(ctx, redriven))

	unknown, err := q.Stats(ctx, "missing")
	require.NoError(t, err)
	require.Equal(t, queue.QueueStats{Name: "missing"}, unknown)
}

func TestImmediateExpiryDoesNotDuplicateWithinPopAndOldTokenCannotSettleReusedID(t *testing.T) {
	q, _ := migratedQueue(t, sqlqueue.WithPollingTimeout(0))
	ctx := context.Background()

	require.NoError(t, q.Push(ctx,
		&queue.Message{ID: "expires-immediately", QueueName: "jobs", VisibilityTimeout: -time.Nanosecond},
		&queue.Message{ID: "normal", QueueName: "jobs", VisibilityTimeout: time.Minute},
	))
	deliveries, err := q.Pop(ctx, "jobs", 10)
	require.NoError(t, err)
	require.Len(t, deliveries, 2)
	require.Len(t, indexByID(deliveries), 2)

	byID := indexByID(deliveries)
	expired := byID["expires-immediately"]
	requireBatchNotFound(t, q.Ack(ctx, expired))
	require.NoError(t, q.Ack(ctx, byID["normal"]))

	first := popOne(t, q, ctx, "jobs")
	require.Equal(t, "expires-immediately", first.ID)
	require.Equal(t, 2, first.Attempt)
	requireBatchNotFound(t, q.Ack(ctx, first))

	q2, _ := migratedQueue(t, sqlqueue.WithPollingTimeout(0))
	original := &queue.Message{ID: "reused", QueueName: "jobs", VisibilityTimeout: time.Minute}
	require.NoError(t, q2.Push(ctx, original))
	oldDelivery := popOne(t, q2, ctx, "jobs")
	require.NoError(t, q2.Ack(ctx, oldDelivery))
	require.NoError(t, q2.Push(ctx, &queue.Message{ID: "reused", QueueName: "jobs", VisibilityTimeout: time.Minute}))
	requireBatchNotFound(t, q2.Ack(ctx, oldDelivery))
	newDelivery := popOne(t, q2, ctx, "jobs")
	require.NotEqual(t, oldDelivery.DriverData, newDelivery.DriverData)
	require.NoError(t, q2.Ack(ctx, newDelivery))
}

func TestPollingCancellationDelayAndEmptyBatches(t *testing.T) {
	q, _ := migratedQueue(t,
		sqlqueue.WithPollingTimeout(time.Second),
		sqlqueue.WithPollingInterval(5*time.Millisecond),
	)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, q.Push(canceled))
	require.NoError(t, q.Ack(canceled))
	require.NoError(t, q.Retry(canceled))
	require.NoError(t, q.DeadLetter(canceled))

	messages, err := q.Pop(canceled, "jobs", 1)
	require.Nil(t, messages)
	require.ErrorIs(t, err, context.Canceled)

	ctx, stop := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, stop)
	started := time.Now()
	messages, err = q.Pop(ctx, "jobs", 1)
	require.Nil(t, messages)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(started), 300*time.Millisecond)

	background := context.Background()
	started = time.Now()
	require.NoError(t, q.Push(background, &queue.Message{
		ID:        "delayed",
		QueueName: "jobs",
		Delay:     80 * time.Millisecond,
	}))
	delivery := popOne(t, q, background, "jobs")
	require.Equal(t, "delayed", delivery.ID)
	require.GreaterOrEqual(t, time.Since(started), 50*time.Millisecond)
	require.NoError(t, q.Ack(background, delivery))

	_, err = q.Pop(background, "jobs", 0)
	require.ErrorIs(t, err, queue.ErrInvalidArgument)
}

func TestConcurrentDuplicatePushHasOneWinner(t *testing.T) {
	q, _ := migratedQueue(t, sqlqueue.WithPollingTimeout(0))
	ctx := context.Background()

	const producers = 24
	start := make(chan struct{})
	results := make(chan error, producers)
	var workers sync.WaitGroup
	for range producers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			results <- q.Push(ctx, &queue.Message{ID: "shared-id", QueueName: "jobs"})
		}()
	}
	close(start)
	workers.Wait()
	close(results)

	successes := 0
	duplicates := 0
	for err := range results {
		if err == nil {
			successes++
			continue
		}
		batchErr := requireBatchError(t, err, 1)
		if errors.Is(batchErr.Failed[0].Err, queue.ErrAlreadyExists) {
			duplicates++
		}
	}
	require.Equal(t, 1, successes)
	require.Equal(t, producers-1, duplicates)

	delivery := popOne(t, q, ctx, "jobs")
	require.NoError(t, q.Ack(ctx, delivery))
}

func TestStorageIsolationAndConcurrentWorkers(t *testing.T) {
	db := openDatabase(t)
	q1, err := sqlqueue.New(db, database.SQLite,
		sqlqueue.WithStorageNamespace("one"),
		sqlqueue.WithPollingTimeout(0),
	)
	require.NoError(t, err)
	q2, err := sqlqueue.New(db, database.SQLite,
		sqlqueue.WithStorageNamespace("two"),
		sqlqueue.WithPollingTimeout(0),
	)
	require.NoError(t, err)
	require.NoError(t, q1.Migrate(context.Background()))

	ctx := context.Background()
	require.NoError(t, q1.Push(ctx, &queue.Message{ID: "same-id", QueueName: "jobs"}))
	require.NoError(t, q2.Push(ctx, &queue.Message{ID: "same-id", QueueName: "jobs"}))

	one := popOne(t, q1, ctx, "jobs")
	two := popOne(t, q2, ctx, "jobs")
	requireBatchNotFound(t, q1.Ack(ctx, two))
	requireBatchNotFound(t, q2.Ack(ctx, one))
	require.NoError(t, q1.Ack(ctx, one))
	require.NoError(t, q2.Ack(ctx, two))

	const messageCount = 40
	for index := range messageCount {
		require.NoError(t, q1.Push(ctx, &queue.Message{
			ID:        fmt.Sprintf("message-%02d", index),
			QueueName: "work",
		}))
	}

	seen := make(map[string]int)
	var seenMu sync.Mutex
	var workers sync.WaitGroup
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				messages, popErr := q1.Pop(ctx, "work", 1)
				if errors.Is(popErr, queue.ErrEmpty) {
					return
				}
				require.NoError(t, popErr)
				message := messages[0]
				seenMu.Lock()
				seen[message.ID]++
				seenMu.Unlock()
				require.NoError(t, q1.Ack(ctx, message))
			}
		}()
	}
	workers.Wait()

	require.Len(t, seen, messageCount)
	for id, count := range seen {
		require.Equal(t, 1, count, id)
	}
}

func migratedQueue(t *testing.T, options ...sqlqueue.Option) (*sqlqueue.Queue, *sql.DB) {
	t.Helper()
	db := openDatabase(t)
	q, err := sqlqueue.New(db, database.SQLite, options...)
	require.NoError(t, err)
	require.NoError(t, q.Migrate(context.Background()))
	return q, db
}

func openDatabase(t *testing.T) *sql.DB {
	t.Helper()
	databasePath := filepath.Join(t.TempDir(), "queue.sqlite")
	dsn := fmt.Sprintf("file:%s?_busy_timeout=5000&_journal_mode=WAL", databasePath)
	db, err := sql.Open("sqlite3", dsn)
	require.NoError(t, err)
	db.SetMaxOpenConns(8)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func newQueue(t *testing.T, db *sql.DB, dialect database.Dialect) error {
	t.Helper()
	_, err := sqlqueue.New(db, dialect)
	return err
}

func popOne(t *testing.T, q queue.Queue, ctx context.Context, queueName string) *queue.Message {
	t.Helper()
	messages, err := q.Pop(ctx, queueName, 1)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	return messages[0]
}

func requireBatchError(t *testing.T, err error, failures int) *queue.BatchError {
	t.Helper()
	require.Error(t, err)
	var batchErr *queue.BatchError
	require.ErrorAs(t, err, &batchErr)
	require.Len(t, batchErr.Failed, failures)
	return batchErr
}

func requireBatchNotFound(t *testing.T, err error) {
	t.Helper()
	batchErr := requireBatchError(t, err, 1)
	require.ErrorIs(t, batchErr.Failed[0].Err, queue.ErrNotFound)
}

func indexByID(messages []*queue.Message) map[string]*queue.Message {
	indexed := make(map[string]*queue.Message, len(messages))
	for _, message := range messages {
		indexed[message.ID] = message
	}
	return indexed
}
