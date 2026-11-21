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

// WithPending locks a batch of unpublished rows and invokes fn while the
// transaction (and therefore the row locks) is held. fn should publish the
// events; rows are marked published only if fn succeeds.
type Store interface {
	WithPending(ctx context.Context, limit int, fn func([]Event) error) error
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

// PGStore locks unpublished rows with SKIP LOCKED inside a transaction so
// multiple relay replicas cannot publish the same event.
type PGStore struct{ Pool *pgxpool.Pool }

func (s *PGStore) WithPending(ctx context.Context, limit int, fn func([]Event) error) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx,
		`SELECT id, topic, partition_key, payload FROM outbox
		 WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return err
	}
	var events []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.Topic, &e.Key, &e.Payload); err != nil {
			rows.Close()
			return err
		}
		events = append(events, e)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if len(events) == 0 {
		return tx.Commit(ctx)
	}
	if err := fn(events); err != nil {
		return err // transaction rolls back; rows stay unpublished
	}

	ids := make([]int64, 0, len(events))
	for _, e := range events {
		ids = append(ids, e.ID)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE outbox SET published_at = now()
		 WHERE id = ANY($1) AND published_at IS NULL`, ids); err != nil {
		return err
	}
	return tx.Commit(ctx)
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
	sent := 0
	err := r.store.WithPending(ctx, r.batch, func(events []Event) error {
		for _, e := range events {
			if err := r.pub.Publish(ctx, e.Topic, e.Key, e.Payload); err != nil {
				return fmt.Errorf("publish event %d: %w", e.ID, err)
			}
			sent++
		}
		return nil
	})
	if err != nil {
		return sent, fmt.Errorf("outbox batch: %w", err)
	}
	return sent, nil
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
