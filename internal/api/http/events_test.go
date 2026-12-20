package http_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	api "github.com/rakib/device-service/internal/api/http"
	"github.com/rakib/device-service/internal/api/http/mocks"
	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/notify"
	notifymocks "github.com/rakib/device-service/internal/notify/mocks"
)

// sseFrame is one parsed server-sent event (or comment block).
type sseFrame struct {
	ID, Event, Data string
	Comments        []string
	Retry           string
}

// sseStream reads frames from an event stream in the background.
type sseStream struct {
	resp   *http.Response
	frames chan sseFrame
	done   chan struct{} // closed when the stream ends
}

func openStream(t *testing.T, url string) *sseStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })

	s := &sseStream{resp: resp, frames: make(chan sseFrame, 64), done: make(chan struct{})}
	if resp.StatusCode != http.StatusOK {
		close(s.done)
		return s
	}
	go func() {
		defer close(s.done)
		sc := bufio.NewScanner(resp.Body)
		var f sseFrame
		for sc.Scan() {
			line := sc.Text()
			switch {
			case line == "":
				s.frames <- f
				f = sseFrame{}
			case strings.HasPrefix(line, ":"):
				f.Comments = append(f.Comments, strings.TrimSpace(line[1:]))
			default:
				k, v, _ := strings.Cut(line, ": ")
				switch k {
				case "id":
					f.ID = v
				case "event":
					f.Event = v
				case "data":
					f.Data = v
				case "retry":
					f.Retry = v
				}
			}
		}
	}()
	return s
}

// next returns the next frame that is not a heartbeat.
func (s *sseStream) next(t *testing.T) sseFrame {
	t.Helper()
	for {
		select {
		case f := <-s.frames:
			if len(f.Comments) == 1 && f.Comments[0] == "heartbeat" && f.Event == "" {
				continue
			}
			return f
		case <-s.done:
			select {
			case f := <-s.frames:
				return f
			default:
			}
			t.Fatal("stream ended")
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for an SSE frame")
		}
	}
}

func (s *sseStream) expectEnd(t *testing.T) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not end")
	}
}

type sseHarness struct {
	t     *testing.T
	url   string
	svc   *mocks.MockDevicesService
	sub   *notifymocks.MockSubscriber
	hub   *notify.Hub
	msgs  chan notify.Message
	unsub atomic.Int32
}

func newSSEHarness(t *testing.T, deps api.ServerDeps, buffer int) *sseHarness {
	t.Helper()
	h := &sseHarness{t: t, svc: &mocks.MockDevicesService{}, msgs: make(chan notify.Message)}
	h.sub = &notifymocks.MockSubscriber{
		MessagesFunc: func() <-chan notify.Message { return h.msgs },
		UnsubscribeFunc: func(context.Context, ...string) error {
			h.unsub.Add(1)
			return nil
		},
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	h.hub = notify.NewHub(notify.HubDeps{Subscriber: h.sub, Logger: quiet, ClientBuffer: buffer})
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() { defer close(runDone); _ = h.hub.Run(ctx) }()

	deps.Logger = quiet
	deps.Devices = h.svc
	deps.Events = h.hub
	srv := httptest.NewServer(api.NewServer(deps).Handler())
	h.url = srv.URL
	t.Cleanup(func() {
		h.hub.Close()
		srv.Close()
		cancel()
		<-runDone
	})

	h.svc.GetFunc = func(_ context.Context, id uuid.UUID) (*domain.Device, error) {
		return &domain.Device{ID: id, Name: "n", Brand: "b", State: domain.StateAvailable}, nil
	}
	return h
}

func (h *sseHarness) publish(id uuid.UUID, seq int64, from, to domain.State) {
	h.t.Helper()
	m, err := notify.NewStateChangedMessage(domain.StateChangedEvent{
		ID: seq, DeviceID: id, PreviousState: from, NewState: to,
		OccurredAt: time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	select {
	case h.msgs <- m:
	case <-time.After(3 * time.Second):
		h.t.Fatal("hub did not take the message")
	}
}

func (h *sseHarness) open(id uuid.UUID, query string) *sseStream {
	h.t.Helper()
	url := h.url + "/v1/devices/" + id.String() + "/events"
	if query != "" {
		url += "?" + query
	}
	return openStream(h.t, url)
}

func expectStateChanged(t *testing.T, f sseFrame, id uuid.UUID, seq string, from, to domain.State) {
	t.Helper()
	if f.Event != "state_changed" || f.ID != seq {
		t.Fatalf("frame = %+v, want state_changed id %s", f, seq)
	}
	var data map[string]string
	if err := json.Unmarshal([]byte(f.Data), &data); err != nil {
		t.Fatalf("data %q: %v", f.Data, err)
	}
	want := map[string]string{
		"device_id":      id.String(),
		"previous_state": from.String(),
		"new_state":      to.String(),
		"changed_at":     "2026-03-04T05:06:07Z",
	}
	for k, v := range want {
		if data[k] != v {
			t.Errorf("data[%s] = %q, want %q", k, data[k], v)
		}
	}
	if len(data) != len(want) {
		t.Errorf("data has unexpected fields: %v", data)
	}
}

func TestDeviceEvents_StreamsStateChanges(t *testing.T) {
	h := newSSEHarness(t, api.ServerDeps{}, 8)
	id := uuid.New()
	s := h.open(id, "")

	if s.resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", s.resp.StatusCode)
	}
	for k, want := range map[string]string{
		"Content-Type":      "text/event-stream",
		"Cache-Control":     "no-cache",
		"X-Accel-Buffering": "no",
	} {
		if got := s.resp.Header.Get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
	if hello := s.next(t); hello.Retry == "" || len(hello.Comments) == 0 {
		t.Errorf("first frame = %+v, want retry + subscribed comment", hello)
	}

	h.publish(id, 1, domain.StateAvailable, domain.StateInUse)
	h.publish(uuid.New(), 2, domain.StateAvailable, domain.StateInUse) // another device
	h.publish(id, 3, domain.StateInUse, domain.StateInactive)

	expectStateChanged(t, s.next(t), id, "1", domain.StateAvailable, domain.StateInUse)
	expectStateChanged(t, s.next(t), id, "3", domain.StateInUse, domain.StateInactive)

	// The device must have been checked after subscribing.
	if n := len(h.svc.GetCalls()); n != 1 {
		t.Errorf("Get calls = %d, want 1", n)
	}
}

func TestDeviceEvents_StateFilter(t *testing.T) {
	h := newSSEHarness(t, api.ServerDeps{}, 8)
	id := uuid.New()
	comma := h.open(id, "states=inactive,%20IN-USE")
	repeated := h.open(id, "states=inactive&states=available")
	comma.next(t)
	repeated.next(t)

	h.publish(id, 1, domain.StateAvailable, domain.StateInUse)
	h.publish(id, 2, domain.StateInUse, domain.StateAvailable)
	h.publish(id, 3, domain.StateAvailable, domain.StateInactive)

	expectStateChanged(t, comma.next(t), id, "1", domain.StateAvailable, domain.StateInUse)
	expectStateChanged(t, comma.next(t), id, "3", domain.StateAvailable, domain.StateInactive)
	expectStateChanged(t, repeated.next(t), id, "2", domain.StateInUse, domain.StateAvailable)
	expectStateChanged(t, repeated.next(t), id, "3", domain.StateAvailable, domain.StateInactive)
}

func TestDeviceEvents_Heartbeat(t *testing.T) {
	h := newSSEHarness(t, api.ServerDeps{SSEHeartbeat: 20 * time.Millisecond}, 8)
	s := h.open(uuid.New(), "")
	s.next(t) // hello
	select {
	case f := <-s.frames:
		if len(f.Comments) != 1 || f.Comments[0] != "heartbeat" {
			t.Fatalf("frame = %+v, want heartbeat", f)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no heartbeat")
	}
}

func TestDeviceEvents_ShutdownClosesStream(t *testing.T) {
	h := newSSEHarness(t, api.ServerDeps{}, 8)
	s := h.open(uuid.New(), "")
	s.next(t)

	h.hub.Close()
	f := s.next(t)
	if f.Event != "stream_closed" || f.Data != `{"reason":"server_shutdown"}` {
		t.Fatalf("frame = %+v, want stream_closed/server_shutdown", f)
	}
	s.expectEnd(t)
}

func TestDeviceEvents_ClientDisconnectUnsubscribes(t *testing.T) {
	h := newSSEHarness(t, api.ServerDeps{}, 8)
	s := h.open(uuid.New(), "")
	s.next(t)
	_ = s.resp.Body.Close()

	deadline := time.Now().Add(3 * time.Second)
	for h.unsub.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("backend not unsubscribed after the client left")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestDeviceEvents_WriteDeadline proves per-write deadlines reach the
// connection through the middleware chain: with a deadline in the past every
// write fails, so the handler gives up instead of streaming.
func TestDeviceEvents_WriteDeadline(t *testing.T) {
	h := newSSEHarness(t, api.ServerDeps{SSEWriteTimeout: time.Nanosecond, SSEHeartbeat: 10 * time.Millisecond}, 8)
	// The client stays connected (the body is only closed at cleanup), so the
	// only way the subscription can end is the server giving up. Even the
	// response headers miss their deadline, so the client typically sees EOF.
	if resp, err := http.Get(h.url + "/v1/devices/" + uuid.NewString() + "/events"); err == nil { //nolint:noctx // test
		t.Cleanup(func() { _ = resp.Body.Close() })
	}

	deadline := time.Now().Add(3 * time.Second)
	for h.unsub.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("stream kept running although writes cannot meet their deadline")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDeviceEvents_Errors(t *testing.T) {
	t.Run("unknown device", func(t *testing.T) {
		h := newSSEHarness(t, api.ServerDeps{}, 8)
		h.svc.GetFunc = func(context.Context, uuid.UUID) (*domain.Device, error) { return nil, domain.ErrNotFound }
		s := h.open(uuid.New(), "")
		if s.resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", s.resp.StatusCode)
		}
		if h.unsub.Load() != 1 {
			t.Error("subscription not released after 404")
		}
	})

	t.Run("malformed id and states", func(t *testing.T) {
		h := newSSEHarness(t, api.ServerDeps{}, 8)
		for _, tc := range []struct{ path, field string }{
			{"/v1/devices/nope/events", "id"},
			{"/v1/devices/" + uuid.NewString() + "/events?states=in-use,broken", "states"},
		} {
			resp, err := http.Get(h.url + tc.path) //nolint:noctx // test
			if err != nil {
				t.Fatal(err)
			}
			var body struct{ Error errorBody }
			_ = json.NewDecoder(resp.Body).Decode(&body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest || body.Error.Field != tc.field {
				t.Errorf("%s: status %d, error %+v", tc.path, resp.StatusCode, body.Error)
			}
		}
		if len(h.sub.SubscribeCalls()) != 0 {
			t.Error("subscribed for an invalid request")
		}
	})

	t.Run("backend unavailable", func(t *testing.T) {
		h := newSSEHarness(t, api.ServerDeps{}, 8)
		h.sub.SubscribeFunc = func(context.Context, ...string) error { return errors.New("redis down") }
		s := h.open(uuid.New(), "")
		if s.resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", s.resp.StatusCode)
		}
	})

	t.Run("not routed without an event subscriber", func(t *testing.T) {
		rec := newHarness(t, nil).do(http.MethodGet, "/v1/devices/"+uuid.NewString()+"/events", "")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", rec.Code)
		}
	})
}
