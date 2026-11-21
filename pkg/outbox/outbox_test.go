package outbox

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// --- test doubles ---------------------------------------------------------

type fakeStore struct {
	events     []Event
	pendingErr error
	marked     []int64
}

func (f *fakeStore) WithPending(ctx context.Context, limit int, fn func([]Event) error) error {
	if f.pendingErr != nil {
		return f.pendingErr
	}
	batch := f.events
	if len(batch) > limit {
		batch = batch[:limit]
	}
	if len(batch) == 0 {
		return nil
	}
	if err := fn(batch); err != nil {
		return err // nothing marked on failure
	}
	for _, e := range batch {
		f.marked = append(f.marked, e.ID)
	}
	return nil
}

type fakePublisher struct {
	got    []Event
	failOn string
}

func (p *fakePublisher) Publish(ctx context.Context, topic, key string, payload []byte) error {
	if topic == p.failOn {
		return errors.New("broker down")
	}
	p.got = append(p.got, Event{Topic: topic, Key: key, Payload: payload})
	return nil
}

// Ensure PGStore satisfies Store at compile time (no live DB needed for tests).
var _ Store = (*PGStore)(nil)
var _ = (*pgxpool.Pool)(nil)

func TestPublishPending(t *testing.T) {
	tests := []struct {
		name       string
		events     []Event
		failOn     string
		wantPub    int
		wantMarked int
		wantErr    bool
	}{
		{name: "empty batch", events: nil, wantPub: 0, wantMarked: 0},
		{
			name: "publishes all and marks",
			events: []Event{
				{ID: 1, Topic: "file.uploaded", Key: "t1", Payload: []byte(`{}`)},
				{ID: 2, Topic: "stage.completed", Key: "f1", Payload: []byte(`{}`)},
			},
			wantPub: 2, wantMarked: 2,
		},
		{
			name: "stops at first failure and does not mark",
			events: []Event{
				{ID: 1, Topic: "file.uploaded", Key: "t1", Payload: []byte(`{}`)},
				{ID: 2, Topic: "bad.topic", Key: "f1", Payload: []byte(`{}`)},
			},
			failOn: "bad.topic", wantPub: 1, wantMarked: 0, wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{events: tc.events}
			pub := &fakePublisher{failOn: tc.failOn}
			r := &Relay{store: store, pub: pub, batch: 100}
			n, err := r.PublishPending(context.Background())
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tc.wantErr)
			}
			if n != tc.wantPub {
				t.Errorf("published %d, want %d", n, tc.wantPub)
			}
			if len(pub.got) != tc.wantPub {
				t.Errorf("publisher got %d messages, want %d", len(pub.got), tc.wantPub)
			}
			if len(store.marked) != tc.wantMarked {
				t.Errorf("marked %d ids, want %d", len(store.marked), tc.wantMarked)
			}
		})
	}
}
