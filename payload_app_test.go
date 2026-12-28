package sqlqueue_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/go-hypercube/go-hypercube/database"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/job"
	"github.com/go-hypercube/go-hypercube/job/payload"
	sqlqueue "github.com/go-hypercube/hypercube-queue-sql"
	"github.com/stretchr/testify/require"
)

// restartJob verifies decrypted application bytes after rebuilding all instances.
type restartJob struct {
	// handle receives decrypted bytes in the reconstructed worker.
	handle func([]byte) error
}

func (restartJob) Name() string                                           { return "restart" }
func (restartJob) RequiresPayloadEncryption() bool                        { return true }
func (j restartJob) Handle(_ context.Context, _ *job.App, b []byte) error { return j.handle(b) }
func TestFreshApplicationEncryptedSQLRecovery(t *testing.T) {
	// Persistent secret configuration is fixed only in this test fixture.
	t.Setenv("JOB_PAYLOAD_REQUIRE_ALL", "true")
	t.Setenv("JOB_PAYLOAD_ACTIVE_KEY_ID", "persistent")
	t.Setenv("JOB_PAYLOAD_KEYS", `{"persistent":"`+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))+`"}`)
	path := filepath.Join(t.TempDir(), "application.sqlite")
	construct := func() (*app.App, *sql.DB, *sqlqueue.Queue) {
		db, err := sql.Open("sqlite3", path)
		require.NoError(t, err)
		q, err := sqlqueue.New(db, database.SQLite, sqlqueue.WithPollingTimeout(0))
		require.NoError(t, err)
		require.NoError(t, q.Migrate(t.Context()))
		protector, err := payload.New(payload.Options{RequireAll: true, ActiveKeyID: "persistent", Keys: map[string][]byte{"persistent": bytes.Repeat([]byte{7}, 32)}})
		require.NoError(t, err)
		a, err := app.New(&app.Options{Queue: q, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), JobPayloadEncryption: protector})
		require.NoError(t, err)
		return a, db, q
	}
	producer, db, transport := construct()
	require.NoError(t, producer.RegisterJob(restartJob{}))
	require.NoError(t, producer.Dispatch(t.Context(), "restart", []byte("confidential"), job.DispatchConfig{}))
	var stored []byte
	var encoding int
	require.NoError(t, db.QueryRow("SELECT payload,payload_encoding FROM hypercube_queue_messages").Scan(&stored, &encoding))
	require.Equal(t, 1, encoding)
	require.NotContains(t, string(stored), "confidential")
	require.NoError(t, producer.Shutdown(t.Context()))
	require.Nil(t, producer.DB())
	require.Nil(t, producer.Cache())
	require.Nil(t, producer.Sessions())
	require.NoError(t, db.PingContext(t.Context()))
	_, err := transport.Stats(t.Context(), "default")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	worker, db, transport := construct()
	defer func() { require.NoError(t, db.Close()) }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	handled := false
	require.NoError(t, worker.RegisterJob(restartJob{handle: func(b []byte) error {
		if string(b) != "confidential" {
			return job.Permanent(errors.New("incorrect decrypted payload"))
		}
		handled = true
		cancel()
		return nil
	}}))
	require.NoError(t, worker.Worker(ctx, app.WorkerOptions{QueueName: "default", Concurrency: 1}))
	require.True(t, handled)
	require.NoError(t, worker.Shutdown(t.Context()))
	_, err = transport.Stats(t.Context(), "default")
	require.NoError(t, err)
	var remaining int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM hypercube_queue_messages").Scan(&remaining))
	require.Zero(t, remaining)
}
