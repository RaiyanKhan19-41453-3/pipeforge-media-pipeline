// Package kafka wraps segmentio/kafka-go with the conventions Pipeforge uses:
// JSON event payloads, hashed partition keys, manual offset commits.
package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

func Brokers(defaultAddr string) []string {
	raw := defaultAddr
	if v, ok := os.LookupEnv("KAFKA_BROKERS"); ok && v != "" {
		raw = v
	}
	out := []string{}
	for _, b := range strings.Split(raw, ",") {
		if b = strings.TrimSpace(b); b != "" {
			out = append(out, b)
		}
	}
	if len(out) == 0 {
		return []string{defaultAddr}
	}
	return out
}

// NewWriter returns a writer with no fixed topic; the topic is set per message.
func NewWriter(brokers []string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async:        false,
		WriteTimeout: 10 * time.Second,
		ReadTimeout:  10 * time.Second,
		MaxAttempts:  5,
		Logger:       kafka.LoggerFunc(func(string, ...interface{}) {}),
		ErrorLogger:  kafka.LoggerFunc(func(string, ...interface{}) {}),
	}
}

func NewReader(brokers []string, topic, group string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        group,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        500 * time.Millisecond,
		StartOffset:    kafka.FirstOffset,
		CommitInterval: 0, // offsets are committed explicitly after handling
		Logger:         kafka.LoggerFunc(func(string, ...interface{}) {}),
		ErrorLogger:    kafka.LoggerFunc(func(string, ...interface{}) {}),
	})
}

func Publish(ctx context.Context, w *kafka.Writer, topic, key string, value any) error {
	b, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	return w.WriteMessages(ctx, kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: b,
	})
}

// EnsureTopics creates the topics if they do not exist. Safe to call repeatedly.
func EnsureTopics(ctx context.Context, brokers []string, topics []string, partitions int) error {
	if partitions < 1 {
		partitions = 1
	}
	var conn *kafka.Conn
	var err error
	for _, b := range brokers {
		conn, err = kafka.DialContext(ctx, "tcp", b)
		if err == nil {
			break
		}
	}
	if conn == nil {
		return fmt.Errorf("dial any broker: %w", err)
	}
	defer conn.Close()

	cfgs := make([]kafka.TopicConfig, 0, len(topics))
	for _, t := range topics {
		cfgs = append(cfgs, kafka.TopicConfig{
			Topic:             t,
			NumPartitions:     partitions,
			ReplicationFactor: 1,
		})
	}
	return conn.CreateTopics(cfgs...)
}
