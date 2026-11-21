// Package outbox implements the transactional outbox pattern.
//
// Producers insert a row into their own `outbox` table inside the same
// transaction as their domain write. A background Relay publishes committed
// rows to Kafka and marks them published. This avoids dual-writing Postgres
// and Kafka.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

type Event struct {
	ID      int64
	Topic   string
	Key     string
	Payload []byte
}

type Store interface {
	Pending(ctx context.Context, limit int) ([]Event, error)
	MarkPublished(ctx context.Context, ids []int64) error
}

type Publisher interface {
	Publish(ctx context.Context, topic, key string, payload []byte) error
}

// Insert writes an event row using an existing transaction.
func Insert(ctx context.Context, tx pgx.Tx, topic, key string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal outbox payload: %w", err)
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox (topic, partition_key, payload) VALUES ($1, $2, $3)`,
		topic, key, b)
	return err
}

// PGStore reads unpublished rows with SKIP LOCKED so multiple replicas are safe.
type PGStore struct{ Pool *pgxpool.Pool }

func (s *PGStore) Pending(ctx context.Context, limit int) ([]Event, error) {
	rows, err := s.Pool.Query(ctx,
		`SELECT id, topic, partition_key, payload FROM outbox
		 WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.Topic, &e.Key, &e.Payload); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *PGStore) MarkPublished(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := s.Pool.Exec(ctx,
		`UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids)
	return err
}

// KafkaPublisher publishes raw JSON payloads through a shared kafka.Writer.
type KafkaPublisher struct{ Writer *kafka.Writer }

func (p *KafkaPublisher) Publish(ctx context.Context, topic, key string, payload []byte) error {
	return p.Writer.WriteMessages(ctx, kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: payload,
	})
}

// Relay drains the outbox into Kafka.
type Relay struct {
	store   Store
	pub     Publisher
	log     *slog.Logger
	batch   int
	interval time.Duration
}

func New(store Store, pub Publisher, log *slog.Logger) *Relay {
	return &Relay{store: store, pub: pub, log: log, batch: 100, interval: 200 * time.Millisecond}
}

// PublishPending publishes one batch and returns how many events were sent.
func (r *Relay) PublishPending(ctx context.Context) (int, error) {
	events, err := r.store.Pending(ctx, r.batch)
	if err != nil {
		return 0, fmt.Errorf("load pending events: %w", err)
	}
	if len(events) == 0 {
		return 0, nil
	}
	published := make([]int64, 0, len(events))
	for _, e := range events {
		if err := r.pub.Publish(ctx, e.Topic, e.Key, e.Payload); err != nil {
			// Leave the row unpublished; it will be retried on the next tick.
			return len(published), fmt.Errorf("publish event %d: %w", e.ID, err)
		}
		published = append(published, e.ID)
	}
	if err := r.store.MarkPublished(ctx, published); err != nil {
		return len(published), fmt.Errorf("mark published: %w", err)
	}
	return len(published), nil
}

func (r *Relay) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			n, err := r.PublishPending(ctx)
			if err != nil && r.log != nil {
				r.log.Warn("outbox publish failed", "published", n, "error", err)
			} else if n > 0 && r.log != nil {
				r.log.Debug("outbox published", "count", n)
			}
		}
	}
}
