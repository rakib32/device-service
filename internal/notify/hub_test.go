package notify_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/notify"
	"github.com/rakib/device-service/internal/notify/mocks"
)

const waitTimeout = 2 * time.Second

type hubHarness struct {
	t    *testing.T
	hub  *notify.Hub
	sub  *mocks.MockSubscriber
	msgs chan notify.Message
	run  chan error
}

// newHarness starts a Hub on a mocked backend. msgs is unbuffered, so a send
// returns only once Run has finished handling the previous message.
func newHarness(t *testing.T, buffer int) *hubHarness {
	t.Helper()
	msgs := make(chan notify.Message)
	sub := &mocks.MockSubscriber{MessagesFunc: func() <-chan notify.Message { return msgs }}
	h := &hubHarness{
		t:    t,
		hub:  notify.NewHub(notify.HubDeps{Subscriber: sub, ClientBuffer: buffer, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}),
		sub:  sub,
		msgs: msgs,
		run:  make(chan error, 1),
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { h.run <- h.hub.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-h.run
	})
	return h
}

func (h *hubHarness) subscribe(id uuid.UUID, states ...domain.State) *notify.Subscription {
	h.t.Helper()
	s, err := h.hub.Subscribe(context.Background(), id, states...)
	if err != nil {
		h.t.Fatalf("Subscribe: %v", err)
	}
	h.t.Cleanup(s.Close)
	return s
}

func (h *hubHarness) publish(evts ...domain.StateChangedEvent) {
	h.t.Helper()
	for _, e := range evts {
		m, err := notify.NewStateChangedMessage(e)
		if err != nil {
			h.t.Fatalf("NewStateChangedMessage: %v", err)
		}
		h.send(m)
	}
}

func (h *hubHarness) send(m notify.Message) {
	h.t.Helper()
	select {
	case h.msgs <- m:
	case <-time.After(waitTimeout):
		h.t.Fatal("hub did not accept message")
	}
}

// flush returns once every previously sent message has been dispatched.
func (h *hubHarness) flush() {
	h.t.Helper()
	h.send(notify.Message{Topic: "flush", Payload: []byte("not json")})
}

func (h *hubHarness) topicCalls() (subs, unsubs []string) {
	for _, c := range h.sub.SubscribeCalls() {
		subs = append(subs, c.Topics...)
	}
	for _, c := range h.sub.UnsubscribeCalls() {
		unsubs = append(unsubs, c.Topics...)
	}
	return subs, unsubs
}

func change(id uuid.UUID, seq int64, from, to domain.State) domain.StateChangedEvent {
	return domain.StateChangedEvent{ID: seq, DeviceID: id, PreviousState: from, NewState: to, OccurredAt: time.Now()}
}

func expectEvent(t *testing.T, s *notify.Subscription, wantID int64) {
	t.Helper()
	select {
	case e := <-s.Events():
		if e.ID != wantID {
			t.Fatalf("got event %d, want %d", e.ID, wantID)
		}
	case <-s.Done():
		t.Fatalf("subscription ended (%v) while waiting for event %d", s.Err(), wantID)
	case <-time.After(waitTimeout):
		t.Fatalf("timed out waiting for event %d", wantID)
	}
}

func expectNoEvent(t *testing.T, s *notify.Subscription) {
	t.Helper()
	select {
	case e := <-s.Events():
		t.Fatalf("unexpected event %+v", e)
	default:
	}
}

func expectEnded(t *testing.T, s *notify.Subscription, want error) {
	t.Helper()
	select {
	case <-s.Done():
	case <-time.After(waitTimeout):
		t.Fatal("subscription not ended")
	}
	if !errors.Is(s.Err(), want) || (want == nil && s.Err() != nil) {
		t.Fatalf("Err() = %v, want %v", s.Err(), want)
	}
}

func TestHub_SubscribesBackendOnlyOnInterestChanges(t *testing.T) {
	h := newHarness(t, 4)
	devA, devB := uuid.New(), uuid.New()

	a1 := h.subscribe(devA)
	a2 := h.subscribe(devA)
	b1 := h.subscribe(devB)
	if a1.DeviceID() != devA {
		t.Errorf("DeviceID = %v, want %v", a1.DeviceID(), devA)
	}

	subs, unsubs := h.topicCalls()
	if want := []string{notify.DeviceTopic(devA), notify.DeviceTopic(devB)}; !equal(subs, want) || len(unsubs) != 0 {
		t.Fatalf("after subscribing: subs=%v unsubs=%v, want subs=%v", subs, unsubs, want)
	}

	a1.Close()
	if _, unsubs = h.topicCalls(); len(unsubs) != 0 {
		t.Fatalf("unsubscribed while a device subscriber remains: %v", unsubs)
	}
	a2.Close()
	a2.Close() // idempotent
	b1.Close()
	if _, unsubs = h.topicCalls(); !equal(unsubs, []string{notify.DeviceTopic(devA), notify.DeviceTopic(devB)}) {
		t.Fatalf("unsubs = %v", unsubs)
	}
	expectEnded(t, a1, nil)

	// Interest comes back: subscribe again.
	h.subscribe(devA)
	if subs, _ = h.topicCalls(); len(subs) != 3 || subs[2] != notify.DeviceTopic(devA) {
		t.Fatalf("subs = %v, want re-subscription to device A", subs)
	}
}

func TestHub_SubscribeBackendError(t *testing.T) {
	h := newHarness(t, 4)
	boom := errors.New("boom")
	h.sub.SubscribeFunc = func(context.Context, ...string) error { return boom }

	dev := uuid.New()
	if _, err := h.hub.Subscribe(context.Background(), dev); !errors.Is(err, boom) {
		t.Fatalf("Subscribe error = %v, want %v", err, boom)
	}

	// Nothing was registered, so the next subscriber retries the backend.
	h.sub.SubscribeFunc = nil
	h.subscribe(dev)
	if n := len(h.sub.SubscribeCalls()); n != 2 {
		t.Fatalf("backend Subscribe calls = %d, want 2", n)
	}
}

func TestHub_DeliversByDeviceAndStateFilter(t *testing.T) {
	h := newHarness(t, 4)
	devA, devB := uuid.New(), uuid.New()
	all := h.subscribe(devA)
	inactiveOnly := h.subscribe(devA, domain.StateInactive)
	inUseOrInactive := h.subscribe(devA, domain.StateInUse, domain.StateInactive)
	other := h.subscribe(devB)

	h.publish(
		change(devA, 1, domain.StateAvailable, domain.StateInUse),
		change(devA, 2, domain.StateInUse, domain.StateInactive),
		change(devA, 3, domain.StateInactive, domain.StateAvailable),
	)
	h.flush()

	expectEvent(t, all, 1)
	expectEvent(t, all, 2)
	expectEvent(t, all, 3)
	expectEvent(t, inactiveOnly, 2)
	expectNoEvent(t, inactiveOnly)
	expectEvent(t, inUseOrInactive, 1)
	expectEvent(t, inUseOrInactive, 2)
	expectNoEvent(t, inUseOrInactive)
	expectNoEvent(t, other)
}

func TestHub_SuppressesRedeliveries(t *testing.T) {
	h := newHarness(t, 8)
	dev := uuid.New()
	s := h.subscribe(dev)

	h.publish(
		change(dev, 2, domain.StateAvailable, domain.StateInUse),
		change(dev, 1, domain.StateInactive, domain.StateAvailable), // older: already superseded
		change(dev, 2, domain.StateAvailable, domain.StateInUse),    // duplicate
		change(dev, 3, domain.StateInUse, domain.StateInactive),
	)
	h.flush()

	expectEvent(t, s, 2)
	expectEvent(t, s, 3)
	expectNoEvent(t, s)
}

func TestHub_IgnoresInvalidMessages(t *testing.T) {
	h := newHarness(t, 4)
	dev := uuid.New()
	s := h.subscribe(dev)

	valid, err := notify.NewStateChangedMessage(change(dev, 1, domain.StateAvailable, domain.StateInUse))
	if err != nil {
		t.Fatal(err)
	}
	h.send(notify.Message{Topic: notify.DeviceTopic(dev), Payload: []byte("garbage")})
	h.send(notify.Message{Topic: notify.DeviceTopic(dev), Payload: []byte(`{"v":9,"type":"device.state_changed","data":{}}`)})
	h.send(notify.Message{Topic: notify.DeviceTopic(uuid.New()), Payload: valid.Payload}) // wrong topic
	h.flush()
	expectNoEvent(t, s)

	h.send(valid)
	h.flush()
	expectEvent(t, s, 1)
}

func TestHub_DisconnectsSlowConsumer(t *testing.T) {
	h := newHarness(t, 1)
	dev := uuid.New()
	slow := h.subscribe(dev)
	fast := h.subscribe(dev)

	h.publish(change(dev, 1, domain.StateAvailable, domain.StateInUse))
	h.flush()
	expectEvent(t, fast, 1)

	h.publish(change(dev, 2, domain.StateInUse, domain.StateInactive)) // overflows slow
	h.flush()
	expectEnded(t, slow, notify.ErrSlowConsumer)
	expectEvent(t, fast, 2)

	if _, unsubs := h.topicCalls(); len(unsubs) != 0 {
		t.Fatalf("unsubscribed while the fast subscriber remains: %v", unsubs)
	}
	slow.Close() // no-op after being dropped
	fast.Close()
	if _, unsubs := h.topicCalls(); !equal(unsubs, []string{notify.DeviceTopic(dev)}) {
		t.Fatalf("unsubs = %v", unsubs)
	}
}

func TestHub_Close(t *testing.T) {
	h := newHarness(t, 4)
	a, b := h.subscribe(uuid.New()), h.subscribe(uuid.New())

	h.hub.Close()
	h.hub.Close() // idempotent
	expectEnded(t, a, notify.ErrHubClosed)
	expectEnded(t, b, notify.ErrHubClosed)

	if _, err := h.hub.Subscribe(context.Background(), uuid.New()); !errors.Is(err, notify.ErrHubClosed) {
		t.Fatalf("Subscribe after Close = %v, want ErrHubClosed", err)
	}
	a.Close()
	if _, unsubs := h.topicCalls(); len(unsubs) != 0 {
		t.Fatalf("closed hub must leave the backend alone, unsubs = %v", unsubs)
	}

	// The backend stream closing after the hub is closed is a clean stop.
	close(h.msgs)
	select {
	case err := <-h.run:
		if err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
		h.run <- nil // for the cleanup
	case <-time.After(waitTimeout):
		t.Fatal("Run did not return")
	}
}

func TestHub_RunFailsWhenBackendStreamCloses(t *testing.T) {
	h := newHarness(t, 4)
	close(h.msgs)
	select {
	case err := <-h.run:
		if err == nil {
			t.Fatal("Run = nil, want error")
		}
		h.run <- nil // for the cleanup
	case <-time.After(waitTimeout):
		t.Fatal("Run did not return")
	}
}

func TestHub_UsesDefaults(t *testing.T) {
	msgs := make(chan notify.Message)
	var deadline time.Time
	sub := &mocks.MockSubscriber{
		MessagesFunc: func() <-chan notify.Message { return msgs },
		SubscribeFunc: func(ctx context.Context, _ ...string) error {
			deadline, _ = ctx.Deadline()
			return nil
		},
	}
	hub := notify.NewHub(notify.HubDeps{Subscriber: sub})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = hub.Run(ctx) }()

	start := time.Now()
	dev := uuid.New()
	s, err := hub.Subscribe(context.Background(), dev)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if d := deadline.Sub(start); d <= 0 || d > notify.DefaultBackendTimeout+time.Second {
		t.Errorf("backend call deadline in %v, want about %v", d, notify.DefaultBackendTimeout)
	}

	// The default queue holds DefaultClientBuffer undelivered events.
	for i := range notify.DefaultClientBuffer {
		m, _ := notify.NewStateChangedMessage(change(dev, int64(i+1), domain.StateAvailable, domain.StateInUse))
		msgs <- m
	}
	msgs <- notify.Message{Topic: "flush"}
	select {
	case <-s.Done():
		t.Fatalf("subscription ended early: %v", s.Err())
	default:
	}
	if got := len(s.Events()); got != notify.DefaultClientBuffer {
		t.Fatalf("queued events = %d, want %d", got, notify.DefaultClientBuffer)
	}
}

// TestHub_ConcurrentSubscribers checks with -race that concurrent subscribe,
// dispatch and close keep backend calls consistent: per topic, Subscribe and
// Unsubscribe strictly alternate, starting with Subscribe and ending with
// Unsubscribe once everybody has left.
func TestHub_ConcurrentSubscribers(t *testing.T) {
	var (
		mu    sync.Mutex
		calls = map[string][]string{}
	)
	record := func(kind string, topics []string) {
		mu.Lock()
		defer mu.Unlock()
		for _, tp := range topics {
			calls[tp] = append(calls[tp], kind)
		}
	}
	msgs := make(chan notify.Message, 64)
	sub := &mocks.MockSubscriber{
		MessagesFunc: func() <-chan notify.Message { return msgs },
		SubscribeFunc: func(_ context.Context, topics ...string) error {
			record("S", topics)
			return nil
		},
		UnsubscribeFunc: func(_ context.Context, topics ...string) error {
			record("U", topics)
			return nil
		},
	}
	hub := notify.NewHub(notify.HubDeps{Subscriber: sub, ClientBuffer: 2, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() { defer close(runDone); _ = hub.Run(ctx) }()

	devices := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}

	stopPublishing := make(chan struct{})
	pubDone := make(chan struct{})
	go func() {
		defer close(pubDone)
		var seq int64
		for {
			select {
			case <-stopPublishing:
				return
			default:
			}
			seq++
			m, _ := notify.NewStateChangedMessage(change(devices[seq%3], seq, domain.StateAvailable, domain.StateInUse))
			msgs <- m
		}
	}()

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 50 {
				s, err := hub.Subscribe(context.Background(), devices[rand.IntN(len(devices))])
				if err != nil {
					t.Error(err)
					return
				}
				select { // sometimes read, sometimes let the queue overflow
				case <-s.Events():
				case <-s.Done():
				default:
				}
				s.Close()
			}
		})
	}
	wg.Wait()
	close(stopPublishing)
	<-pubDone
	cancel()
	<-runDone

	mu.Lock()
	defer mu.Unlock()
	for _, d := range devices {
		seq := calls[notify.DeviceTopic(d)]
		if len(seq) == 0 || len(seq)%2 != 0 {
			t.Fatalf("device %v: calls %v, want alternating S/U pairs", d, seq)
		}
		for i, k := range seq {
			if want := []string{"S", "U"}[i%2]; k != want {
				t.Fatalf("device %v: call %d = %s, want %s (%v)", d, i, k, want, seq)
			}
		}
	}
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
