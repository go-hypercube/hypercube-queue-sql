package sqlqueue

import (
	"database/sql"
	"fmt"
	"time"

	"github.com/go-hypercube/go-hypercube/queue"
)

const recordColumns = `message_key, message_id, queue_name, job_namespace, job_name,
	payload_encoding, payload, payload_present, extra, extra_present, visibility_timeout_ns,
	delay_ns, attempt, delivery_token`

type rowScanner interface {
	Scan(dest ...any) error
}

type storedRecord struct {
	messageKey    string
	message       queue.Message
	deliveryToken string
}

type deliveryToken struct {
	Scope string
	Value string
}

func scanRecord(scanner rowScanner) (storedRecord, error) {
	var (
		encoding        int64
		record          storedRecord
		id              []byte
		queueName       []byte
		namespace       []byte
		jobName         []byte
		payload         []byte
		payloadPresent  int
		extra           []byte
		extraPresent    int
		visibilityNanos int64
		delayNanos      int64
		attempt         int64
		storedToken     sql.NullString
	)
	if err := scanner.Scan(
		&record.messageKey,
		&id,
		&queueName,
		&namespace,
		&jobName,
		&encoding,
		&payload,
		&payloadPresent,
		&extra,
		&extraPresent,
		&visibilityNanos,
		&delayNanos,
		&attempt,
		&storedToken,
	); err != nil {
		return storedRecord{}, err
	}

	if encoding < 0 || encoding > 255 {
		return storedRecord{}, fmt.Errorf("sql queue: payload encoding outside uint8 range")
	}
	maxInt := int64(^uint(0) >> 1)
	if attempt < 0 || attempt > maxInt {
		return storedRecord{}, fmt.Errorf("sql queue: stored attempt %d is outside the Go int range", attempt)
	}
	if payloadPresent == 0 {
		payload = nil
	} else if payload == nil {
		payload = []byte{}
	}
	if extraPresent == 0 {
		extra = nil
	} else if extra == nil {
		extra = []byte{}
	}

	record.message = queue.Message{
		ID:                string(id),
		QueueName:         string(queueName),
		Namespace:         string(namespace),
		JobName:           string(jobName),
		Delay:             time.Duration(delayNanos),
		PayloadEncoding:   queue.PayloadEncoding(encoding),
		Payload:           cloneBytes(payload),
		Extra:             cloneBytes(extra),
		Attempt:           int(attempt),
		VisibilityTimeout: time.Duration(visibilityNanos),
	}
	if storedToken.Valid {
		record.deliveryToken = storedToken.String
	}
	return record, nil
}

func (r *storedRecord) lockedDelivery(scope, token string) *queue.Message {
	r.message.Attempt++
	r.message.Delay = 0
	return r.claimedDelivery(scope, token)
}

func (r *storedRecord) claimedDelivery(scope, token string) *queue.Message {
	r.message.DriverData = deliveryToken{Scope: scope, Value: token}
	message := r.message
	message.Payload = cloneBytes(r.message.Payload)
	message.Extra = cloneBytes(r.message.Extra)
	return &message
}

func nullableBytes(value []byte) ([]byte, int) {
	if value == nil {
		return nil, 0
	}
	return value, 1
}

func cloneBytes(value []byte) []byte {
	if value == nil {
		return nil
	}
	cloned := make([]byte, len(value))
	copy(cloned, value)
	return cloned
}
