//go:build integration

package redis_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/notify"
	"github.com/rakib/device-service/internal/notify/notifytest"
	notifyredis "github.com/rakib/device-service/internal/notify/redis"
	"github.com/rakib/device-service/internal/testutil/redistest"
)

var redisAddr string

func TestMain(m *testing.M) {
	ctx := context.Background()
	r, err := redistest.Start(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	redisAddr = r.Addr
	code := m.Run()
	r.Stop()
	os.Exit(code)
}

func newBackend(t *testing.T) *notifyredis.Backend {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, err := notifyredis.New(ctx, notifyredis.Options{Addr: redisAddr})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func TestConformance(t *testing.T) {
	t.Run("SharedConnection", func(t *testing.T) {
		notifytest.Run(t, func(t *testing.T) (notify.Publisher, notify.Subscriber) {
			b := newBackend(t)
			return b, b
		})
	})
	t.Run("SeparateConnections", func(t *testing.T) {
		notifytest.Run(t, func(t *testing.T) (notify.Publisher, notify.Subscriber) {
			return newBackend(t), newBackend(t)
		})
	})
}

func TestBackend_Close(t *testing.T) {
	b := newBackend(t)
	ctx := context.Background()
	if err := b.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if err := b.Subscribe(ctx, notify.DeviceTopic(uuid.New())); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	select {
	case _, ok := <-b.Messages():
		if ok {
			t.Fatal("unexpected message after Close")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Messages not closed after Close")
	}

	topic := notify.DeviceTopic(uuid.New())
	if err := b.Publish(ctx, notify.Message{Topic: topic}); !errors.Is(err, notifyredis.ErrClosed) {
		t.Errorf("Publish after Close = %v, want ErrClosed", err)
	}
	if err := b.Subscribe(ctx, topic); !errors.Is(err, notifyredis.ErrClosed) {
		t.Errorf("Subscribe after Close = %v, want ErrClosed", err)
	}
	if err := b.Unsubscribe(ctx, topic); !errors.Is(err, notifyredis.ErrClosed) {
		t.Errorf("Unsubscribe after Close = %v, want ErrClosed", err)
	}
}

func TestBackend_SubscribeHonoursContext(t *testing.T) {
	b := newBackend(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := b.Subscribe(ctx, notify.DeviceTopic(uuid.New())); err == nil {
		t.Fatal("expected error for cancelled context")
	}
}

func TestNew_Unreachable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := notifyredis.New(ctx, notifyredis.Options{Addr: "127.0.0.1:1"}); err == nil {
		t.Fatal("expected error for unreachable redis")
	}
}

// TestHubsAcrossReplicas simulates two replicas, each with its own backend
// connection and Hub: an event published once reaches subscribers on both.
func TestHubsAcrossReplicas(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	publisher := newBackend(t)
	deviceID := uuid.New()

	hubs := make([]*notify.Hub, 2)
	var subs []*notify.Subscription
	for i := range hubs {
		hubs[i] = notify.NewHub(notify.HubDeps{Subscriber: newBackend(t)})
		go func() { _ = hubs[i].Run(ctx) }()
		t.Cleanup(hubs[i].Close)
		s, err := hubs[i].Subscribe(ctx, deviceID)
		if err != nil {
			t.Fatalf("Subscribe on hub %d: %v", i, err)
		}
		subs = append(subs, s)
	}
	// A filtered subscriber on hub 0 that only wants inactive devices.
	filtered, err := hubs[0].Subscribe(ctx, deviceID, domain.StateInactive)
	if err != nil {
		t.Fatalf("filtered Subscribe: %v", err)
	}

	events := []domain.StateChangedEvent{
		{ID: 1, DeviceID: deviceID, PreviousState: domain.StateAvailable, NewState: domain.StateInUse, OccurredAt: time.Now()},
		{ID: 2, DeviceID: deviceID, PreviousState: domain.StateInUse, NewState: domain.StateInactive, OccurredAt: time.Now()},
	}
	var msgs []notify.Message
	for _, e := range events {
		m, err := notify.NewStateChangedMessage(e)
		if err != nil {
			t.Fatalf("NewStateChangedMessage: %v", err)
		}
		msgs = append(msgs, m)
	}
	// Redelivery of event 1 (at-least-once relay) must be suppressed.
	msgs = append(msgs, msgs[0])
	if err := publisher.Publish(ctx, msgs...); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	for i, s := range subs {
		for _, want := range events {
			got := receive(t, s)
			if got.ID != want.ID || got.NewState != want.NewState || got.PreviousState != want.PreviousState {
				t.Fatalf("hub %d: got %+v, want %+v", i, got, want)
			}
		}
	}
	if got := receive(t, filtered); got.ID != 2 {
		t.Fatalf("filtered subscriber got event %d, want 2", got.ID)
	}
	for i, s := range append(subs, filtered) {
		select {
		case e := <-s.Events():
			t.Errorf("subscriber %d: unexpected extra event %+v", i, e)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func receive(t *testing.T, s *notify.Subscription) domain.StateChangedEvent {
	t.Helper()
	select {
	case e := <-s.Events():
		return e
	case <-s.Done():
		t.Fatalf("subscription ended: %v", s.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for event")
	}
	return domain.StateChangedEvent{}
}
