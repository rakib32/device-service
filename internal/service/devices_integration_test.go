//go:build integration

package service_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/notify"
	notifyredis "github.com/rakib/device-service/internal/notify/redis"
	"github.com/rakib/device-service/internal/outbox"
	"github.com/rakib/device-service/internal/repository"
	"github.com/rakib/device-service/internal/service"
)

// stack is the full notification path of one or more replicas sharing
// Postgres and Redis: service -> outbox -> relay(s) -> Redis -> hub.
type stack struct {
	svc *service.Devices
	hub *notify.Hub
}

// newStack wires a service whose writes are relayed by `relays` competing
// relays (simulating replicas) and observed through one hub.
func newStack(t *testing.T, relays int) *stack {
	t.Helper()
	pg.Reset(t)
	ctx, cancel := context.WithCancel(context.Background())
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	newBackend := func() *notifyredis.Backend {
		b, err := notifyredis.New(ctx, notifyredis.Options{Addr: redisAddr})
		if err != nil {
			t.Fatalf("redis: %v", err)
		}
		return b
	}

	var (
		wg       sync.WaitGroup
		backends []*notifyredis.Backend
		first    *outbox.Relay
	)
	for range relays {
		b := newBackend()
		backends = append(backends, b)
		r := outbox.NewRelay(outbox.RelayDeps{
			Store:        repository.NewOutbox(database),
			Txr:          database,
			Publisher:    b,
			Logger:       quiet,
			PollInterval: 50 * time.Millisecond,
			BatchSize:    5,
		})
		if first == nil {
			first = r
		}
		wg.Go(func() { _ = r.Run(ctx) })
	}

	hubBackend := newBackend()
	backends = append(backends, hubBackend)
	hub := notify.NewHub(notify.HubDeps{Subscriber: hubBackend, Logger: quiet, ClientBuffer: 256})
	wg.Go(func() { _ = hub.Run(ctx) })

	t.Cleanup(func() {
		hub.Close()
		cancel()
		wg.Wait()
		for _, b := range backends {
			_ = b.Close()
		}
	})

	return &stack{
		svc: service.NewDevices(service.DevicesDeps{
			DevicesRepo: repository.NewDevices(database),
			Outbox:      repository.NewOutbox(database),
			Txr:         database,
			Dispatcher:  first, // the other relays only poll
		}),
		hub: hub,
	}
}

func (s *stack) subscribe(t *testing.T, d *domain.Device) *notify.Subscription {
	t.Helper()
	sub, err := s.hub.Subscribe(context.Background(), d.ID)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	t.Cleanup(sub.Close)
	return sub
}

func (s *stack) create(t *testing.T) *domain.Device {
	t.Helper()
	d, err := s.svc.Create(context.Background(), service.CreateDeviceInput{Name: "Pixel 9", Brand: "Google"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return d
}

func (s *stack) setState(t *testing.T, d *domain.Device, st domain.State) {
	t.Helper()
	if _, err := s.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{State: &st}); err != nil {
		t.Fatalf("Update(state=%s): %v", st, err)
	}
}

func next(t *testing.T, sub *notify.Subscription) domain.StateChangedEvent {
	t.Helper()
	select {
	case e := <-sub.Events():
		return e
	case <-sub.Done():
		t.Fatalf("subscription ended: %v", sub.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a state change event")
	}
	return domain.StateChangedEvent{}
}

func expectTransition(t *testing.T, e domain.StateChangedEvent, from, to domain.State) {
	t.Helper()
	if e.PreviousState != from || e.NewState != to {
		t.Fatalf("event %d: %s -> %s, want %s -> %s", e.ID, e.PreviousState, e.NewState, from, to)
	}
}

func TestStateChangesReachSubscribers(t *testing.T) {
	s := newStack(t, 1)
	d := s.create(t)
	sub := s.subscribe(t, d)
	second := s.subscribe(t, d)

	s.setState(t, d, domain.StateInUse)
	e1 := next(t, sub)
	expectTransition(t, e1, domain.StateAvailable, domain.StateInUse)
	if e1.DeviceID != d.ID || e1.ID == 0 || e1.OccurredAt.IsZero() {
		t.Fatalf("event = %+v", e1)
	}

	// Rejected (name frozen while in use) and non-state updates emit nothing.
	other := "Other"
	if _, err := s.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{Name: &other}); !errors.Is(err, domain.ErrDeviceInUse) {
		t.Fatalf("rename in use: err = %v, want ErrDeviceInUse", err)
	}
	s.setState(t, d, domain.StateAvailable)
	if _, err := s.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{Name: &other}); err != nil {
		t.Fatalf("rename: %v", err)
	}
	s.setState(t, d, domain.StateInactive)

	expectTransition(t, next(t, sub), domain.StateInUse, domain.StateAvailable)
	e3 := next(t, sub)
	expectTransition(t, e3, domain.StateAvailable, domain.StateInactive)
	if e3.ID <= e1.ID {
		t.Errorf("event ids not increasing: %d then %d", e1.ID, e3.ID)
	}
	// Every subscriber of the device sees the same changes.
	expectTransition(t, next(t, second), domain.StateAvailable, domain.StateInUse)
	expectTransition(t, next(t, second), domain.StateInUse, domain.StateAvailable)
	expectTransition(t, next(t, second), domain.StateAvailable, domain.StateInactive)

	// In-use devices cannot be deleted; others can.
	s.setState(t, d, domain.StateInUse)
	if err := s.svc.Delete(context.Background(), d.ID); !errors.Is(err, domain.ErrDeviceInUse) {
		t.Fatalf("Delete in use: err = %v, want ErrDeviceInUse", err)
	}
	s.setState(t, d, domain.StateAvailable)
	if err := s.svc.Delete(context.Background(), d.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := s.svc.Get(context.Background(), d.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Get after delete: err = %v, want ErrNotFound", err)
	}
}

// TestConcurrentUpdatesArriveAsConsistentChain hammers one device from many
// goroutines while two relays compete. The row lock serialises the updates,
// so subscribers must see an unbroken chain (each previous state equals the
// last new state) with strictly increasing ids, and no duplicates.
func TestConcurrentUpdatesArriveAsConsistentChain(t *testing.T) {
	s := newStack(t, 2)
	d := s.create(t)
	sub := s.subscribe(t, d)

	var wg sync.WaitGroup
	states := domain.States()
	for range 8 {
		wg.Go(func() {
			for range 15 {
				st := states[rand.IntN(len(states))]
				if _, err := s.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{State: &st}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()

	// Every committed state change left exactly one outbox row.
	conn, err := pgx.Connect(context.Background(), pg.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var changes int
	if err := conn.QueryRow(context.Background(),
		`SELECT count(*) FROM device_state_outbox WHERE device_id = $1`, d.ID).Scan(&changes); err != nil {
		t.Fatal(err)
	}
	if changes == 0 {
		t.Skip("random states produced no change")
	}

	prev := domain.StateAvailable
	var lastID int64
	for i := range changes {
		e := next(t, sub)
		if e.PreviousState != prev {
			t.Fatalf("event %d (id %d): previous %s, want %s", i, e.ID, e.PreviousState, prev)
		}
		if e.ID <= lastID {
			t.Fatalf("event %d: id %d after %d", i, e.ID, lastID)
		}
		prev, lastID = e.NewState, e.ID
	}
	select {
	case e := <-sub.Events():
		t.Fatalf("unexpected extra event %+v", e)
	case <-time.After(300 * time.Millisecond):
	}

	final, err := s.svc.Get(context.Background(), d.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final.State != prev {
		t.Fatalf("final state %s, last event says %s", final.State, prev)
	}
}
