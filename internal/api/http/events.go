package http

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/notify"
)

// SSE defaults.
const (
	DefaultSSEHeartbeat    = 15 * time.Second
	DefaultSSEWriteTimeout = 10 * time.Second
	// sseRetry tells EventSource clients how long to wait before reconnecting.
	sseRetry = 3 * time.Second
)

// EventSubscriber subscribes to committed state changes of a device.
type EventSubscriber interface {
	Subscribe(ctx context.Context, deviceID uuid.UUID, states ...domain.State) (*notify.Subscription, error)
}

// stateChangedEvent is the data of a "state_changed" SSE event.
type stateChangedEvent struct {
	DeviceID      uuid.UUID `json:"device_id" format:"uuid"`
	PreviousState string    `json:"previous_state" enums:"available,in-use,inactive" example:"available"`
	NewState      string    `json:"new_state" enums:"available,in-use,inactive" example:"in-use"`
	ChangedAt     time.Time `json:"changed_at" format:"date-time"`
}

// streamClosedEvent is the data of the final "stream_closed" SSE event.
type streamClosedEvent struct {
	Reason string `json:"reason" enums:"server_shutdown,slow_consumer"`
}

// deviceEvents godoc
//
//	@Summary		Subscribe to device state changes
//	@Description	Server-Sent Events stream of the device's committed state changes. Each change is an event "state_changed" whose id is a per-change sequence number (strictly increasing per device) and whose data is a stateChangedEvent. Comment lines are sent as heartbeats. When the server ends the stream (shutdown, or the client could not keep up) it sends a final "stream_closed" event; clients should reconnect and re-read the device. Changes made while disconnected are not replayed. Create and delete are not state changes and produce no events.
//	@Tags			devices
//	@Produce		text/event-stream
//	@Param			id		path		string				true	"Device ID"	format(uuid)
//	@Param			states	query		string				false	"Only report changes to these states (comma-separated)"	example(in-use,inactive)
//	@Success		200		{object}	stateChangedEvent	"Event stream; the schema describes each event's data"
//	@Failure		400		{object}	errorResponse		"Malformed ID or states"
//	@Failure		404		{object}	errorResponse
//	@Failure		503		{object}	errorResponse		"Notifications unavailable"
//	@Router			/v1/devices/{id}/events [get]
func (s *Server) deviceEvents(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	states, err := parseStates(r.URL.Query()["states"])
	if err != nil {
		s.writeError(w, r, err)
		return
	}

	// Subscribe before checking that the device exists, so that no change
	// committed after that check can be missed.
	sub, err := s.events.Subscribe(r.Context(), id, states...)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			s.logger.ErrorContext(r.Context(), "failed to subscribe to device events",
				"err", err, "device_id", id, "request_id", RequestIDFrom(r.Context()))
		}
		writeErrorBody(w, http.StatusServiceUnavailable, codeUnavailable, "notifications are temporarily unavailable", "")
		return
	}
	defer sub.Close()

	if _, err := s.devices.Get(r.Context(), id); err != nil {
		s.writeError(w, r, err)
		return
	}

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // disable proxy buffering (nginx)
	w.WriteHeader(http.StatusOK)

	stream := &sseWriter{w: w, rc: http.NewResponseController(w), timeout: s.sseWriteTimeout}
	if err := stream.send(fmt.Sprintf("retry: %d\n: subscribed to %s\n\n", sseRetry.Milliseconds(), id)); err != nil {
		return
	}

	heartbeat := time.NewTicker(s.sseHeartbeat)
	defer heartbeat.Stop()
	for {
		var frame string
		select {
		case <-r.Context().Done():
			return
		case <-sub.Done():
			reason := "server_shutdown"
			if errors.Is(sub.Err(), notify.ErrSlowConsumer) {
				reason = "slow_consumer"
			}
			_ = stream.send(eventFrame("", "stream_closed", streamClosedEvent{Reason: reason}))
			return
		case e := <-sub.Events():
			frame = eventFrame(strconv.FormatInt(e.ID, 10), "state_changed", stateChangedEvent{
				DeviceID:      e.DeviceID,
				PreviousState: e.PreviousState.String(),
				NewState:      e.NewState.String(),
				ChangedAt:     e.OccurredAt.UTC(),
			})
		case <-heartbeat.C:
			frame = ": heartbeat\n\n"
		}
		if err := stream.send(frame); err != nil {
			s.logger.DebugContext(r.Context(), "event stream write failed", "err", err, "device_id", id)
			return
		}
	}
}

// parseStates accepts comma-separated and/or repeated "states" values.
func parseStates(values []string) ([]domain.State, error) {
	var states []domain.State
	for _, v := range values {
		for part := range strings.SplitSeq(v, ",") {
			if strings.TrimSpace(part) == "" {
				continue
			}
			st, err := domain.ParseState(part)
			if err != nil {
				var ve *domain.ValidationError
				if errors.As(err, &ve) {
					return nil, &domain.ValidationError{Field: "states", Reason: ve.Reason}
				}
				return nil, err
			}
			states = append(states, st)
		}
	}
	return states, nil
}

func eventFrame(id, event string, data any) string {
	// The event types are plain structs; marshaling cannot fail.
	b, _ := json.Marshal(data)
	var sb strings.Builder
	if id != "" {
		sb.WriteString("id: " + id + "\n")
	}
	sb.WriteString("event: " + event + "\n")
	sb.WriteString("data: ")
	sb.Write(b)
	sb.WriteString("\n\n")
	return sb.String()
}

// sseWriter writes and flushes frames, giving each write its own deadline
// so that the server-wide WriteTimeout does not cut long-lived streams while
// a stuck client still cannot hold a goroutine forever.
type sseWriter struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	timeout time.Duration
}

func (s *sseWriter) send(frame string) error {
	if err := s.rc.SetWriteDeadline(time.Now().Add(s.timeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	// Frames are text/event-stream built from parsed UUIDs and encoding/json
	// output (which escapes <, > and &), not HTML.
	if _, err := s.w.Write([]byte(frame)); err != nil { //nolint:gosec // G705 false positive, see above
		return err
	}
	return s.rc.Flush()
}
