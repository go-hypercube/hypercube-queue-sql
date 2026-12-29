package sqlqueue

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"

	"github.com/go-hypercube/go-hypercube/queue"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

func TestLiveQueue(t *testing.T) {
	for _, tc := range []struct {
		env, driver string
		dialect     database.Dialect
	}{
		{"POSTGRES_DSN", "pgx", database.Postgres}, {"MYSQL_DSN", "mysql", database.MySQL},
	} {
		t.Run(tc.env, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if dsn == "" {
				t.Skip("set " + tc.env + " for live integration")
			}
			liveQueueContract(t, tc.driver, dsn, tc.dialect)
		})
	}
}

// TestLiveQueue exercises native backend scripts and cross-client ownership.
func liveQueueContract(t *testing.T, driver, dsn string, dialect database.Dialect) {
	t.Helper()
	open := func() *sql.DB {
		db, err := sql.Open(driver, dsn)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, db.PingContext(ctx), driver+" readiness")
		db.SetMaxOpenConns(8)
		return db
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	first, second := open(), open()
	t.Run("lifecycle", func(t *testing.T) {
		q, peer := queues(t, first, second, dialect)
		input := &queue.Message{ID: "id", QueueName: "jobs", PayloadEncoding: queue.PayloadEncoding(237), Payload: []byte("original"), VisibilityTimeout: time.Minute}
		require.NoError(t, q.Push(ctx, input))
		liveBatchError(t, peer.Push(ctx, &queue.Message{ID: "id", QueueName: "other"}), queue.ErrAlreadyExists)
		input.Payload[0] = 'X'
		delivery := livePop(t, ctx, peer, "jobs")
		require.Equal(t, input.PayloadEncoding, delivery.PayloadEncoding)
		require.Equal(t, []byte("original"), delivery.Payload)
		require.Equal(t, 1, delivery.Attempt)
		require.NoError(t, q.ExtendVisibility(ctx, time.Hour, delivery))
		_, err := q.Pop(ctx, "jobs", 1)
		require.ErrorIs(t, err, queue.ErrEmpty)
		delivery.Payload = []byte("retried")
		delivery.Delay = 30 * time.Millisecond
		require.NoError(t, q.Retry(ctx, delivery))
		delivery = livePop(t, ctx, peer, "jobs")
		require.Equal(t, input.PayloadEncoding, delivery.PayloadEncoding)
		require.Equal(t, 2, delivery.Attempt)
		require.Equal(t, []byte("retried"), delivery.Payload)
		require.NoError(t, q.DeadLetter(ctx, delivery))
		stats, err := peer.Stats(ctx, "jobs")
		require.NoError(t, err)
		require.EqualValues(t, 1, stats.Dead)
		n, err := peer.Redrive(ctx, "jobs", 1)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		delivery = livePop(t, ctx, q, "jobs")
		require.Equal(t, input.PayloadEncoding, delivery.PayloadEncoding)
		require.Equal(t, 1, delivery.Attempt)
		require.NoError(t, peer.Ack(ctx, delivery))
		stats, err = q.Stats(ctx, "jobs")
		require.NoError(t, err)
		require.Equal(t, queue.QueueStats{Name: "jobs"}, stats)
	})
	t.Run("visibility", func(t *testing.T) {
		q, peer := queues(t, first, second, dialect)
		require.NoError(t, q.Push(ctx, &queue.Message{ID: "lease", QueueName: "jobs", VisibilityTimeout: 100 * time.Millisecond}))
		old := livePop(t, ctx, q, "jobs")
		require.NoError(t, peer.ExtendVisibility(ctx, time.Hour, old))
		timer := time.NewTimer(150 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		_, err := peer.Pop(ctx, "jobs", 1)
		require.ErrorIs(t, err, queue.ErrEmpty)
		// Shorten the extended lease and wait for real server-time reclamation.
		require.NoError(t, q.ExtendVisibility(ctx, 30*time.Millisecond, old))
		current := livePop(t, ctx, peer, "jobs")
		require.Equal(t, 2, current.Attempt)
		liveBatchError(t, q.Ack(ctx, old), queue.ErrNotFound)
		require.NoError(t, q.Ack(ctx, current))
	})
	t.Run("concurrent-claims", func(t *testing.T) {
		q, peer := queues(t, first, second, dialect)
		for i := range 32 {
			require.NoError(t, q.Push(ctx, &queue.Message{ID: fmt.Sprint(i), QueueName: "jobs"}))
		}
		type result struct {
			messages []*queue.Message
			err      error
		}
		results := make(chan result, 8)
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				worker := q
				if i%2 == 1 {
					worker = peer
				}
				var all []*queue.Message
				for {
					messages, err := worker.Pop(ctx, "jobs", 4)
					if err == queue.ErrEmpty {
						results <- result{all, nil}
						return
					}
					if err != nil {
						results <- result{all, err}
						return
					}
					all = append(all, messages...)
				}
			})
		}
		wg.Wait()
		close(results)
		seen := map[string]bool{}
		for r := range results {
			require.NoError(t, r.err)
			for _, msg := range r.messages {
				require.False(t, seen[msg.ID], "duplicate claim")
				seen[msg.ID] = true
			}
			require.NoError(t, peer.Ack(ctx, r.messages...))
		}
		require.Len(t, seen, 32)
	})
	t.Run("namespace-isolation", func(t *testing.T) {
		q, peer := queues(t, first, second, dialect)
		other, _ := queues(t, first, second, dialect)
		require.NoError(t, q.Push(ctx, &queue.Message{ID: "same", QueueName: "jobs"}))
		require.NoError(t, other.Push(ctx, &queue.Message{ID: "same", QueueName: "jobs"}))
		require.NoError(t, peer.Ack(ctx, livePop(t, ctx, peer, "jobs")))
		stats, err := other.Stats(ctx, "jobs")
		require.NoError(t, err)
		require.EqualValues(t, 1, stats.Ready)
	})
}

func livePop(t *testing.T, ctx context.Context, q *Queue, name string) *queue.Message {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		messages, err := q.Pop(ctx, name, 1)
		if err == nil {
			require.Len(t, messages, 1)
			return messages[0]
		}
		require.ErrorIs(t, err, queue.ErrEmpty)
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-timer.C:
			t.Fatal("delivery did not become visible")
		}
	}
}

func queues(t *testing.T, first, second *sql.DB, dialect database.Dialect, options ...Option) (*Queue, *Queue) {
	t.Helper()
	options = append(options, WithPollingTimeout(0), WithStorageNamespace("hc-queue-test:"+rand.Text()))
	q, err := New(first, dialect, options...)
	require.NoError(t, err)
	peer, err := New(second, dialect, options...)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, q.Migrate(ctx))
	assertNumericPrimaryKeys(t, first, dialect, "hypercube_queue_messages")
	require.NoError(t, q.Migrate(ctx))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := second.ExecContext(ctx, q.dialect.Bind("DELETE FROM hypercube_queue_messages WHERE storage_scope=?"), q.storageScope)
		require.NoError(t, err)
	})
	return q, peer
}

func liveBatchError(t *testing.T, err, want error) {
	t.Helper()
	var batch *queue.BatchError
	require.ErrorAs(t, err, &batch)
	require.Len(t, batch.Failed, 1)
	require.ErrorIs(t, batch.Failed[0].Err, want)
}

// TestLiveQueueSkipLocked proves one locked message cannot stall other work.
func TestLiveQueueSkipLocked(t *testing.T) {
	for _, tc := range []struct {
		env, driver string
		dialect     database.Dialect
	}{
		{"POSTGRES_DSN", "pgx", database.Postgres}, {"MYSQL_DSN", "mysql", database.MySQL},
	} {
		t.Run(tc.env, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if dsn == "" {
				t.Skip("set " + tc.env + " for live integration")
			}
			open := func() *sql.DB {
				t.Helper()
				db, err := sql.Open(tc.driver, dsn)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				return db
			}
			first, second := open(), open()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.NoError(t, first.PingContext(ctx), tc.env+" readiness")
			q, peer := queues(t, first, second, tc.dialect)
			require.NoError(t, q.Push(ctx, &queue.Message{ID: "locked", QueueName: "jobs"}, &queue.Message{ID: "free", QueueName: "jobs"}))
			tx, err := first.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer rollback(tx)
			var key string
			require.NoError(t, tx.QueryRowContext(ctx, tc.dialect.Bind("SELECT message_key FROM hypercube_queue_messages WHERE storage_scope=? AND message_key=? FOR UPDATE"), q.storageScope, hashKey("locked")).Scan(&key))
			bounded, stop := context.WithTimeout(ctx, 2*time.Second)
			deliveries, err := peer.Pop(bounded, "jobs", 2)
			stop()
			require.NoError(t, err, "Pop must skip locked rows")
			require.Len(t, deliveries, 1)
			require.Equal(t, "free", deliveries[0].ID)
			require.NoError(t, peer.Ack(ctx, deliveries...))
			require.NoError(t, tx.Rollback())
			// Drop the producing connection pool before consuming persisted work.
			require.NoError(t, first.Close())
			require.NoError(t, peer.Ack(ctx, livePop(t, ctx, peer, "jobs")))
		})
	}
}

// TestLivePostgresFreshSchema checks creation and repeated setup of a fresh
// schema, then verifies that it can persist payload encoding directly.
func TestLivePostgresFreshSchema(t *testing.T) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set POSTGRES_DSN for live integration")
	}
	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	db.SetMaxOpenConns(1)
	schema := "hc_payload_" + rand.Text()
	_, err = db.ExecContext(t.Context(), `CREATE SCHEMA "`+schema+`"`)
	require.NoError(t, err)
	defer func() {
		_, err := db.ExecContext(context.Background(), `DROP SCHEMA "`+schema+`" CASCADE`)
		require.NoError(t, err)
	}()
	_, err = db.ExecContext(t.Context(), `SET search_path TO "`+schema+`"`)
	require.NoError(t, err)
	q, err := New(db, database.Postgres)
	require.NoError(t, err)
	require.NoError(t, q.Migrate(t.Context()))
	require.NoError(t, q.Migrate(t.Context()))
	require.NoError(t, q.Push(t.Context(), &queue.Message{ID: "fresh-schema", QueueName: "jobs", PayloadEncoding: queue.PayloadEncoding(237)}))
	messages, err := q.Pop(t.Context(), "jobs", 1)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, queue.PayloadEncoding(237), messages[0].PayloadEncoding)
	require.NoError(t, q.Ack(t.Context(), messages...))
}
