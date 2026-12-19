package notify

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/attribute"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/telemetry"
)

const tracerScope = "github.com/rakib/device-service/internal/notify"

// Hub defaults.
const (
	DefaultClientBuffer   = 16
	DefaultBackendTimeout = 5 * time.Second
)

var (
	// ErrHubClosed ends every subscription when the hub shuts down, and is
	// returned by Subscribe afterwards.
	ErrHubClosed = errors.New("notification hub closed")
	// ErrSlowConsumer ends a subscription whose queue overflowed. The client
	// missed events and should reconnect and re-read the device.
	ErrSlowConsumer = errors.New("subscriber too slow: events dropped")
)

// HubDeps holds the dependencies of a Hub.
type HubDeps struct {
	Subscriber Subscriber
	Logger     *slog.Logger
	// ClientBuffer bounds each subscription's queue (default DefaultClientBuffer).
	ClientBuffer int
	// BackendTimeout bounds each backend Subscribe/Unsubscribe call
	// (default DefaultBackendTimeout).
	BackendTimeout time.Duration
}

// Hub multiplexes one backend subscription per device onto any number of
// local subscriptions.
//
// The backend subscribes to a device topic when the first local subscriber
// for that device arrives and unsubscribes when the last one leaves, so each
// replica only receives traffic for devices it has clients for. Each local
// subscription has its own bounded queue; a subscriber that falls behind is
// disconnected with ErrSlowConsumer instead of stalling the others.
type Hub struct {
	sub     Subscriber
	logger  *slog.Logger
	buffer  int
	timeout time.Duration

	// topicMu serialises the per-device subscriber count transitions
	// (0 -> 1, 1 -> 0) with the matching backend calls, so a Subscribe racing
	// the removal of the last subscriber can never end up unsubscribed.
	topicMu sync.Mutex

	mu      sync.RWMutex // guards clients and closed
	clients map[uuid.UUID]map[*Subscription]struct{}
	closed  bool
}

// NewHub creates a Hub. Call Run to start delivering events.
func NewHub(deps HubDeps) *Hub {
	h := &Hub{
		sub:     deps.Subscriber,
		logger:  deps.Logger,
		buffer:  deps.ClientBuffer,
		timeout: deps.BackendTimeout,
		clients: make(map[uuid.UUID]map[*Subscription]struct{}),
	}
	if h.logger == nil {
		h.logger = slog.Default()
	}
	if h.buffer <= 0 {
		h.buffer = DefaultClientBuffer
	}
	if h.timeout <= 0 {
		h.timeout = DefaultBackendTimeout
	}
	return h
}

// Subscribe registers a subscriber for state changes of deviceID. If states is
// non-empty, only changes whose new state is one of them are delivered.
//
// When Subscribe returns, every change published from then on is delivered
// (subject to the filter) until the subscription ends. The caller must call
// Close on the returned Subscription when done.
func (h *Hub) Subscribe(ctx context.Context, deviceID uuid.UUID, states ...domain.State) (s *Subscription, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "Hub.Subscribe",
		attribute.String("device.id", deviceID.String()))
	defer telemetry.EndSpan(span, &err)

	h.topicMu.Lock()
	defer h.topicMu.Unlock()

	h.mu.RLock()
	closed, n := h.closed, len(h.clients[deviceID])
	h.mu.RUnlock()
	if closed {
		return nil, ErrHubClosed
	}

	if n == 0 {
		bctx, cancel := context.WithTimeout(ctx, h.timeout)
		defer cancel()
		if err := h.sub.Subscribe(bctx, DeviceTopic(deviceID)); err != nil {
			return nil, errors.Wrap(err, "failed to subscribe to device topic")
		}
	}

	s = newSubscription(h, deviceID, states, h.buffer)

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrHubClosed
	}
	set := h.clients[deviceID]
	if set == nil {
		set = make(map[*Subscription]struct{})
		h.clients[deviceID] = set
	}
	set[s] = struct{}{}
	return s, nil
}

// Run delivers backend messages to local subscribers until ctx is cancelled.
// It must be called exactly once. It returns an error only if the backend
// closes its message stream while the hub is still open.
func (h *Hub) Run(ctx context.Context) error {
	msgs := h.sub.Messages()
	for {
		select {
		case <-ctx.Done():
			return nil
		case m, ok := <-msgs:
			if !ok {
				if ctx.Err() != nil || h.isClosed() {
					return nil
				}
				return errors.New("notification backend closed its message stream")
			}
			h.handle(m)
		}
	}
}

// Close ends all subscriptions with ErrHubClosed and rejects new ones. It does
// not close the backend.
func (h *Hub) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	var all []*Subscription
	for _, set := range h.clients {
		for s := range set {
			all = append(all, s)
		}
	}
	h.clients = make(map[uuid.UUID]map[*Subscription]struct{})
	h.mu.Unlock()

	for _, s := range all {
		s.end(ErrHubClosed)
	}
}

func (h *Hub) isClosed() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.closed
}

func (h *Hub) handle(m Message) {
	evt, err := DecodeStateChanged(m.Payload)
	if err != nil {
		h.logger.Warn("dropping undecodable notification", "topic", m.Topic, "err", err)
		return
	}
	if m.Topic != DeviceTopic(evt.DeviceID) {
		h.logger.Warn("dropping notification published on the wrong topic",
			"topic", m.Topic, "device_id", evt.DeviceID)
		return
	}
	h.dispatch(evt)
}

func (h *Hub) dispatch(evt domain.StateChangedEvent) {
	var slow []*Subscription

	h.mu.RLock()
	for s := range h.clients[evt.DeviceID] {
		if !s.accept(evt) {
			continue
		}
		select {
		case s.events <- evt:
		default:
			slow = append(slow, s)
		}
	}
	h.mu.RUnlock()

	for _, s := range slow {
		if s.end(ErrSlowConsumer) {
			h.logger.Warn("disconnecting slow subscriber", "device_id", evt.DeviceID, "buffer", h.buffer)
			h.remove(s)
		}
	}
}

// remove unregisters s and, if it was the device's last local subscriber,
// unsubscribes from the device topic.
func (h *Hub) remove(s *Subscription) {
	h.topicMu.Lock()
	defer h.topicMu.Unlock()

	h.mu.Lock()
	set := h.clients[s.deviceID]
	if _, ok := set[s]; !ok {
		h.mu.Unlock()
		return
	}
	delete(set, s)
	last := len(set) == 0
	if last {
		delete(h.clients, s.deviceID)
	}
	closed := h.closed
	h.mu.Unlock()

	if !last || closed {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), h.timeout)
	defer cancel()
	if err := h.sub.Unsubscribe(ctx, DeviceTopic(s.deviceID)); err != nil {
		// Harmless: stray messages for the device are dropped, and the next
		// subscriber re-subscribes idempotently.
		h.logger.Warn("failed to unsubscribe from device topic", "device_id", s.deviceID, "err", err)
	}
}

// Subscription is one subscriber's stream of state changes for a device.
type Subscription struct {
	hub      *Hub
	deviceID uuid.UUID
	states   map[domain.State]struct{} // nil: all states
	events   chan domain.StateChangedEvent
	done     chan struct{}

	// lastID is only accessed by the hub's single Run goroutine.
	lastID int64

	once sync.Once
	mu   sync.Mutex
	err  error
}

func newSubscription(h *Hub, deviceID uuid.UUID, states []domain.State, buffer int) *Subscription {
	s := &Subscription{
		hub:      h,
		deviceID: deviceID,
		events:   make(chan domain.StateChangedEvent, buffer),
		done:     make(chan struct{}),
	}
	if len(states) > 0 {
		s.states = make(map[domain.State]struct{}, len(states))
		for _, st := range states {
			s.states[st] = struct{}{}
		}
	}
	return s
}

// DeviceID returns the device this subscription follows.
func (s *Subscription) DeviceID() uuid.UUID { return s.deviceID }

// Events delivers state changes in commit order. It is never closed; select
// on Done as well.
func (s *Subscription) Events() <-chan domain.StateChangedEvent { return s.events }

// Done is closed when the subscription ends.
func (s *Subscription) Done() <-chan struct{} { return s.done }

// Err reports why the subscription ended: nil after Close, ErrSlowConsumer or
// ErrHubClosed otherwise. It returns nil while the subscription is active.
func (s *Subscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close ends the subscription. It is safe to call more than once.
func (s *Subscription) Close() {
	if s.end(nil) {
		s.hub.remove(s)
	}
}

// end marks the subscription as finished and reports whether this call did it.
func (s *Subscription) end(err error) bool {
	ended := false
	s.once.Do(func() {
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		close(s.done)
		ended = true
	})
	return ended
}

// accept drops redeliveries (the relay publishes at least once, in outbox id
// order) and applies the state filter.
func (s *Subscription) accept(evt domain.StateChangedEvent) bool {
	if evt.ID != 0 {
		if evt.ID <= s.lastID {
			return false
		}
		s.lastID = evt.ID
	}
	if s.states == nil {
		return true
	}
	_, ok := s.states[evt.NewState]
	return ok
}
