package sqlqueue_test

import (
	"bytes"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"

	"github.com/go-hypercube/go-hypercube/job/payload"
	"github.com/go-hypercube/go-hypercube/queue"
	sqlqueue "github.com/go-hypercube/hypercube-queue-sql"
	"github.com/stretchr/testify/require"
)

func TestEncryptedPayloadRestartAndRedrive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.sqlite")
	// Fixed key is a test fixture. Production key material must persist externally.
	newProtector := func(id string) *payload.Protector {
		p, e := payload.New(payload.Options{ActiveKeyID: id, Keys: map[string][]byte{id: bytes.Repeat([]byte{7}, 32)}})
		require.NoError(t, e)
		return p
	}
	connect := func() (*sql.DB, *sqlqueue.Queue) {
		db, e := sql.Open("sqlite3", path)
		require.NoError(t, e)
		q, e := sqlqueue.New(db, database.SQLite, sqlqueue.WithPollingTimeout(0))
		require.NoError(t, e)
		require.NoError(t, q.Migrate(t.Context()))
		return db, q
	}
	m := payload.Metadata{MessageID: "id", QueueName: "jobs", JobName: "test"}
	protected, e := newProtector("old").Seal(t.Context(), m, []byte("secret"))
	require.NoError(t, e)
	db, q := connect()
	require.NoError(t, q.Push(t.Context(), &queue.Message{ID: m.MessageID, QueueName: m.QueueName, JobName: m.JobName, Payload: protected, PayloadEncoding: queue.PayloadEncodingEncrypted, VisibilityTimeout: time.Minute}))
	require.NoError(t, db.Close())
	db, q = connect()
	defer func() { require.NoError(t, db.Close()) }()
	messages, e := q.Pop(t.Context(), "jobs", 1)
	require.NoError(t, e)
	require.Len(t, messages, 1)
	msg := messages[0]
	require.Equal(t, protected, msg.Payload)
	require.Equal(t, queue.PayloadEncodingEncrypted, msg.PayloadEncoding)
	_, e = newProtector("new").Open(t.Context(), m, msg.Payload)
	require.ErrorIs(t, e, payload.ErrUnknownKey)
	require.NoError(t, q.DeadLetter(t.Context(), msg))
	n, e := q.Redrive(t.Context(), "jobs", 1)
	require.NoError(t, e)
	require.Equal(t, 1, n)
	messages, e = q.Pop(t.Context(), "jobs", 1)
	require.NoError(t, e)
	require.Len(t, messages, 1)
	msg = messages[0]
	require.Equal(t, 1, msg.Attempt)
	require.Equal(t, protected, msg.Payload)
	require.Equal(t, queue.PayloadEncodingEncrypted, msg.PayloadEncoding)
	opened, e := newProtector("old").Open(t.Context(), m, msg.Payload)
	require.NoError(t, e)
	require.Equal(t, []byte("secret"), opened)
	require.NoError(t, q.Ack(t.Context(), msg))
}

func TestPayloadEncodingStoredRange(t *testing.T) {
	for _, encoding := range []int{-1, 256, 237} {
		q, db := migratedQueue(t, sqlqueue.WithPollingTimeout(0))
		require.NoError(t, q.Push(t.Context(), &queue.Message{ID: "range", QueueName: "jobs"}))
		_, err := db.Exec("UPDATE hypercube_queue_messages SET payload_encoding = ?", encoding)
		require.NoError(t, err)
		messages, err := q.Pop(t.Context(), "jobs", 1)
		if encoding == 237 {
			require.NoError(t, err)
			require.Len(t, messages, 1)
			require.Equal(t, queue.PayloadEncoding(237), messages[0].PayloadEncoding)
		} else {
			require.Error(t, err)
			require.Empty(t, messages)
		}
	}
}
