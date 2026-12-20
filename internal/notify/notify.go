// Package notify fans committed device state changes out to subscribers.
//
// It defines the transport-agnostic pub/sub ports (Publisher, Subscriber),
// the versioned wire envelope carried over them, and the Hub that turns a
// single backend subscription per device into many bounded, filtered,
// in-process client streams.
//
// Backends (Redis today; NATS, Kafka, ... later) live in sub-packages, satisfy
// the ports structurally, and are only imported by the composition root.
// Every backend must pass the conformance suite in notify/notifytest.
package notify

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"

	"github.com/rakib/device-service/internal/domain"
)

//go:generate moq -pkg mocks -rm -stub -skip-ensure -out ./mocks/publisher.go . Publisher:MockPublisher
//go:generate moq -pkg mocks -rm -stub -skip-ensure -out ./mocks/subscriber.go . Subscriber:MockSubscriber

// Message is one payload on one topic, as moved by a pub/sub backend.
// Backends treat Payload as opaque bytes.
type Message struct {
	Topic   string
	Payload []byte
}

// Publisher sends messages to a pub/sub backend.
//
// Publish must preserve the order of msgs for subscribers of the same topic
// and return an error unless every message was handed to the backend.
type Publisher interface {
	Publish(ctx context.Context, msgs ...Message) error
}

// Subscriber receives messages for a dynamic set of topics over a single
// backend subscription.
//
// When Subscribe returns nil, messages published to those topics afterwards
// are delivered on Messages, in publish order per topic. When Unsubscribe
// returns nil, messages published to those topics afterwards are not
// delivered. Subscribing to an already subscribed topic and unsubscribing from
// an unknown topic are no-ops. Messages is closed when the backend is closed.
type Subscriber interface {
	Subscribe(ctx context.Context, topics ...string) error
	Unsubscribe(ctx context.Context, topics ...string) error
	Messages() <-chan Message
}

// DeviceTopic is the topic carrying state changes of one device. Backends may
// map it onto their own naming rules, but must round-trip it unchanged in
// Message.Topic.
func DeviceTopic(id uuid.UUID) string {
	return "devices." + id.String() + ".state"
}

// Envelope metadata for state change messages.
const (
	EnvelopeVersion        = 1
	TypeDeviceStateChanged = "device.state_changed"
)

// ErrUnsupportedMessage is returned when decoding a payload with an unknown
// envelope version or type. Consumers should skip such messages so that
// producers can be upgraded before consumers.
var ErrUnsupportedMessage = errors.New("unsupported message")

type envelope struct {
	Version int             `json:"v"`
	Type    string          `json:"type"`
	Data    json.RawMessage `json:"data"`
}

type stateChangedData struct {
	ID            int64        `json:"id"`
	DeviceID      uuid.UUID    `json:"device_id"`
	PreviousState domain.State `json:"previous_state"`
	NewState      domain.State `json:"new_state"`
	OccurredAt    time.Time    `json:"occurred_at"`
}

// NewStateChangedMessage encodes evt into a message on the device's topic.
func NewStateChangedMessage(evt domain.StateChangedEvent) (Message, error) {
	data, err := json.Marshal(stateChangedData{
		ID:            evt.ID,
		DeviceID:      evt.DeviceID,
		PreviousState: evt.PreviousState,
		NewState:      evt.NewState,
		OccurredAt:    evt.OccurredAt.UTC(),
	})
	if err != nil {
		return Message{}, errors.Wrap(err, "failed to encode state change")
	}
	payload, err := json.Marshal(envelope{Version: EnvelopeVersion, Type: TypeDeviceStateChanged, Data: data})
	if err != nil {
		return Message{}, errors.Wrap(err, "failed to encode envelope")
	}
	return Message{Topic: DeviceTopic(evt.DeviceID), Payload: payload}, nil
}

// DecodeStateChanged decodes a payload produced by NewStateChangedMessage.
func DecodeStateChanged(payload []byte) (domain.StateChangedEvent, error) {
	var env envelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return domain.StateChangedEvent{}, errors.Wrap(err, "failed to decode envelope")
	}
	if env.Version != EnvelopeVersion || env.Type != TypeDeviceStateChanged {
		return domain.StateChangedEvent{}, errors.Wrapf(ErrUnsupportedMessage, "v=%d type=%q", env.Version, env.Type)
	}
	var d stateChangedData
	if err := json.Unmarshal(env.Data, &d); err != nil {
		return domain.StateChangedEvent{}, errors.Wrap(err, "failed to decode state change")
	}
	if d.DeviceID == uuid.Nil || !d.PreviousState.Valid() || !d.NewState.Valid() {
		return domain.StateChangedEvent{}, errors.New("invalid state change payload")
	}
	return domain.StateChangedEvent{
		ID:            d.ID,
		DeviceID:      d.DeviceID,
		PreviousState: d.PreviousState,
		NewState:      d.NewState,
		OccurredAt:    d.OccurredAt,
	}, nil
}
