package outbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/notify"
	notifymocks "github.com/rakib/device-service/internal/notify/mocks"
	"github.com/rakib/device-service/internal/outbox"
	"github.com/rakib/device-service/internal/outbox/mocks"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func passthroughTx() *mocks.MockTransactioner {
	return &mocks.MockTransactioner{
		WithinTxFunc: func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) },
	}
}

func events(dev uuid.UUID, ids ...int64) []domain.StateChangedEvent {
	out := make([]domain.StateChangedEvent, len(ids))
	for i, id := range ids {
		out[i] = domain.StateChangedEvent{ID: id, DeviceID: dev, PreviousState: domain.StateAvailable, NewState: domain.StateInUse, OccurredAt: time.Now()}
	}
	return out
}

func lockedStore(evts []domain.StateChangedEvent) *mocks.MockStore {
	return &mocks.MockStore{
		TryLockFunc: func(context.Context) (bool, error) { return true, nil },
		ClaimUnpublishedFunc: func(context.Context, int) ([]domain.StateChangedEvent, error) {
			return evts, nil
		},
	}
}

func TestRelayOnce_PublishesAndMarksInOrder(t *testing.T) {
	dev := uuid.New()
	store := lockedStore(events(dev, 3, 4, 7))
	pub := &notifymocks.MockPublisher{}
	r := outbox.NewRelay(outbox.RelayDeps{Store: store, Txr: passthroughTx(), Publisher: pub, Logger: quiet, BatchSize: 10})

	n, err := r.RelayOnce(context.Background())
	if err != nil || n != 3 {
		t.Fatalf("RelayOnce = %d, %v; want 3, nil", n, err)
	}
	if got := store.ClaimUnpublishedCalls()[0].Limit; got != 10 {
		t.Errorf("claim limit = %d, want 10", got)
	}

	calls := pub.PublishCalls()
	if len(calls) != 1 || len(calls[0].Msgs) != 3 {
		t.Fatalf("publish calls = %+v", calls)
	}
	for i, want := range []int64{3, 4, 7} {
		m := calls[0].Msgs[i]
		if m.Topic != notify.DeviceTopic(dev) {
			t.Errorf("msg %d topic = %q", i, m.Topic)
		}
		evt, err := notify.DecodeStateChanged(m.Payload)
		if err != nil || evt.ID != want {
			t.Errorf("msg %d = %+v, %v; want id %d", i, evt, err, want)
		}
	}
	if marks := store.MarkPublishedCalls(); len(marks) != 1 || len(marks[0].Ids) != 3 || marks[0].Ids[2] != 7 {
		t.Fatalf("mark calls = %+v", marks)
	}
}

func TestRelayOnce_SkipsWhenLockedElsewhere(t *testing.T) {
	store := &mocks.MockStore{TryLockFunc: func(context.Context) (bool, error) { return false, nil }}
	pub := &notifymocks.MockPublisher{}
	r := outbox.NewRelay(outbox.RelayDeps{Store: store, Txr: passthroughTx(), Publisher: pub, Logger: quiet})

	if n, err := r.RelayOnce(context.Background()); n != 0 || err != nil {
		t.Fatalf("RelayOnce = %d, %v", n, err)
	}
	if len(store.ClaimUnpublishedCalls()) != 0 || len(pub.PublishCalls()) != 0 {
		t.Fatal("claimed or published without the lock")
	}
}

func TestRelayOnce_NothingPending(t *testing.T) {
	store := lockedStore(nil)
	pub := &notifymocks.MockPublisher{}
	r := outbox.NewRelay(outbox.RelayDeps{Store: store, Txr: passthroughTx(), Publisher: pub, Logger: quiet})

	if n, err := r.RelayOnce(context.Background()); n != 0 || err != nil {
		t.Fatalf("RelayOnce = %d, %v", n, err)
	}
	if len(pub.PublishCalls()) != 0 || len(store.MarkPublishedCalls()) != 0 {
		t.Fatal("published or marked an empty batch")
	}
}

func TestRelayOnce_Errors(t *testing.T) {
	boom := errors.New("boom")
	dev := uuid.New()
	tests := map[string]struct {
		setup      func(*mocks.MockStore, *notifymocks.MockPublisher)
		wantMarked bool
	}{
		"lock": {setup: func(s *mocks.MockStore, _ *notifymocks.MockPublisher) {
			s.TryLockFunc = func(context.Context) (bool, error) { return false, boom }
		}},
		"claim": {setup: func(s *mocks.MockStore, _ *notifymocks.MockPublisher) {
			s.ClaimUnpublishedFunc = func(context.Context, int) ([]domain.StateChangedEvent, error) { return nil, boom }
		}},
		"publish": {setup: func(_ *mocks.MockStore, p *notifymocks.MockPublisher) {
			p.PublishFunc = func(context.Context, ...notify.Message) error { return boom }
		}},
		"mark": {
			setup: func(s *mocks.MockStore, _ *notifymocks.MockPublisher) {
				s.MarkPublishedFunc = func(context.Context, []int64) error { return boom }
			},
			wantMarked: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			store := lockedStore(events(dev, 1))
			pub := &notifymocks.MockPublisher{}
			tc.setup(store, pub)
			r := outbox.NewRelay(outbox.RelayDeps{Store: store, Txr: passthroughTx(), Publisher: pub, Logger: quiet})

			n, err := r.RelayOnce(context.Background())
			if !errors.Is(err, boom) || n != 0 {
				t.Fatalf("RelayOnce = %d, %v; want 0, %v", n, err, boom)
			}
			if marked := len(store.MarkPublishedCalls()) > 0; marked != tc.wantMarked {
				t.Errorf("marked = %v, want %v", marked, tc.wantMarked)
			}
		})
	}
}

// runRelay starts r.Run and returns a stop function that waits for it.
func runRelay(t *testing.T, r *outbox.Relay) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	stop = func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Run did not stop")
		}
	}
	t.Cleanup(func() { cancel() })
	return stop
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRun_WakeTriggersCycle(t *testing.T) {
	var cycles atomic.Int32
	store := &mocks.MockStore{TryLockFunc: func(context.Context) (bool, error) {
		cycles.Add(1)
		return true, nil
	}}
	r := outbox.NewRelay(outbox.RelayDeps{
		Store: store, Txr: passthroughTx(), Publisher: &notifymocks.MockPublisher{}, Logger: quiet,
		PollInterval: time.Hour, CleanupInterval: time.Hour,
	})
	stop := runRelay(t, r)

	eventually(t, "the initial cycle", func() bool { return cycles.Load() == 1 })
	r.Wake()
	r.Wake() // coalesced with the first
	eventually(t, "a woken cycle", func() bool { return cycles.Load() >= 2 })
	stop()
	if n := cycles.Load(); n > 3 {
		t.Errorf("cycles = %d, want at most 3", n)
	}
}

func TestRun_DrainsFullBatchesWithoutWaiting(t *testing.T) {
	dev := uuid.New()
	var mu sync.Mutex
	pending := events(dev, 1, 2, 3, 4, 5)
	store := &mocks.MockStore{
		TryLockFunc: func(context.Context) (bool, error) { return true, nil },
		ClaimUnpublishedFunc: func(_ context.Context, limit int) ([]domain.StateChangedEvent, error) {
			mu.Lock()
			defer mu.Unlock()
			n := min(limit, len(pending))
			batch := pending[:n]
			pending = pending[n:]
			return batch, nil
		},
	}
	pub := &notifymocks.MockPublisher{}
	r := outbox.NewRelay(outbox.RelayDeps{
		Store: store, Txr: passthroughTx(), Publisher: pub, Logger: quiet,
		BatchSize: 2, PollInterval: time.Hour, CleanupInterval: time.Hour,
	})
	stop := runRelay(t, r)

	// Batches of 2, 2, 1: the last one is partial, so the relay then sleeps.
	eventually(t, "all batches", func() bool { return len(pub.PublishCalls()) == 3 })
	stop()
	if n := len(store.ClaimUnpublishedCalls()); n != 3 {
		t.Errorf("claims = %d, want 3 (no extra cycle before the poll interval)", n)
	}
}

func TestRun_BacksOffOnFailure(t *testing.T) {
	var (
		mu     sync.Mutex
		starts []time.Time
	)
	store := &mocks.MockStore{TryLockFunc: func(context.Context) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		starts = append(starts, time.Now())
		return false, errors.New("db down")
	}}
	r := outbox.NewRelay(outbox.RelayDeps{
		Store: store, Txr: passthroughTx(), Publisher: &notifymocks.MockPublisher{}, Logger: quiet,
		PollInterval: 10 * time.Millisecond, MaxBackoff: 40 * time.Millisecond, CleanupInterval: time.Hour,
	})
	stop := runRelay(t, r)

	eventually(t, "five attempts", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(starts) >= 5
	})
	r.Wake() // ignored while backing off
	stop()

	mu.Lock()
	defer mu.Unlock()
	// Gaps: 20ms, 40ms, 40ms (capped), ...
	for i, minGap := range []time.Duration{20, 40, 40} {
		if gap := starts[i+2].Sub(starts[i+1]); gap < minGap*time.Millisecond*9/10 {
			t.Errorf("gap %d = %v, want >= %v", i+1, gap, minGap*time.Millisecond)
		}
	}
}

func TestRun_CleansUpOldEvents(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	store := lockedStore(nil)
	store.DeletePublishedBeforeFunc = func(context.Context, time.Time) (int64, error) { return 2, nil }
	r := outbox.NewRelay(outbox.RelayDeps{
		Store: store, Txr: passthroughTx(), Publisher: &notifymocks.MockPublisher{}, Logger: quiet,
		PollInterval: time.Hour, Retention: 3 * time.Hour,
		Now: func() time.Time { return now },
	})
	stop := runRelay(t, r)

	eventually(t, "cleanup", func() bool { return len(store.DeletePublishedBeforeCalls()) == 1 })
	stop()
	if got, want := store.DeletePublishedBeforeCalls()[0].Cutoff, now.Add(-3*time.Hour); !got.Equal(want) {
		t.Errorf("cutoff = %v, want %v", got, want)
	}
}

func TestRun_CleanupFailureIsNotFatal(t *testing.T) {
	store := lockedStore(nil)
	store.DeletePublishedBeforeFunc = func(context.Context, time.Time) (int64, error) { return 0, errors.New("boom") }
	r := outbox.NewRelay(outbox.RelayDeps{
		Store: store, Txr: passthroughTx(), Publisher: &notifymocks.MockPublisher{}, Logger: quiet,
		PollInterval: 5 * time.Millisecond, CleanupInterval: time.Millisecond,
	})
	stop := runRelay(t, r)
	eventually(t, "repeated cleanups", func() bool { return len(store.DeletePublishedBeforeCalls()) >= 2 })
	stop()
}

func TestNewRelay_Defaults(t *testing.T) {
	store := lockedStore(nil)
	r := outbox.NewRelay(outbox.RelayDeps{Store: store, Txr: passthroughTx(), Publisher: &notifymocks.MockPublisher{}})
	if _, err := r.RelayOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := store.ClaimUnpublishedCalls()[0].Limit; got != outbox.DefaultBatchSize {
		t.Errorf("batch size = %d, want %d", got, outbox.DefaultBatchSize)
	}
}
