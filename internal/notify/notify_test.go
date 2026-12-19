package notify_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/notify"
)

func TestDeviceTopic(t *testing.T) {
	id := uuid.MustParse("0190a8f2-7b3c-7d4e-8f00-112233445566")
	if got, want := notify.DeviceTopic(id), "devices.0190a8f2-7b3c-7d4e-8f00-112233445566.state"; got != want {
		t.Fatalf("DeviceTopic = %q, want %q", got, want)
	}
}

func TestStateChangedMessage_RoundTrip(t *testing.T) {
	loc := time.FixedZone("X", 3600)
	evt := domain.StateChangedEvent{
		ID:            42,
		DeviceID:      uuid.New(),
		PreviousState: domain.StateAvailable,
		NewState:      domain.StateInUse,
		OccurredAt:    time.Date(2026, 1, 2, 3, 4, 5, 6000, loc),
	}
	msg, err := notify.NewStateChangedMessage(evt)
	if err != nil {
		t.Fatalf("NewStateChangedMessage: %v", err)
	}
	if msg.Topic != notify.DeviceTopic(evt.DeviceID) {
		t.Errorf("Topic = %q", msg.Topic)
	}

	got, err := notify.DecodeStateChanged(msg.Payload)
	if err != nil {
		t.Fatalf("DecodeStateChanged: %v", err)
	}
	if got.ID != evt.ID || got.DeviceID != evt.DeviceID || got.PreviousState != evt.PreviousState ||
		got.NewState != evt.NewState || !got.OccurredAt.Equal(evt.OccurredAt) {
		t.Fatalf("round trip = %+v, want %+v", got, evt)
	}
	if got.OccurredAt.Location() != time.UTC {
		t.Errorf("OccurredAt location = %v, want UTC", got.OccurredAt.Location())
	}
}

func TestDecodeStateChanged_Errors(t *testing.T) {
	id := uuid.New().String()
	tests := map[string]struct {
		payload     string
		unsupported bool
	}{
		"malformed":       {payload: `{`},
		"future version":  {payload: `{"v":2,"type":"device.state_changed","data":{}}`, unsupported: true},
		"unknown type":    {payload: `{"v":1,"type":"device.created","data":{}}`, unsupported: true},
		"missing version": {payload: `{"type":"device.state_changed","data":{}}`, unsupported: true},
		"bad data":        {payload: `{"v":1,"type":"device.state_changed","data":"x"}`},
		"nil device":      {payload: `{"v":1,"type":"device.state_changed","data":{"previous_state":"available","new_state":"in-use"}}`},
		"bad state": {
			payload: `{"v":1,"type":"device.state_changed","data":{"device_id":"` + id + `","previous_state":"broken","new_state":"in-use"}}`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := notify.DecodeStateChanged([]byte(tc.payload))
			if err == nil {
				t.Fatal("expected error")
			}
			if got := errors.Is(err, notify.ErrUnsupportedMessage); got != tc.unsupported {
				t.Errorf("errors.Is(err, ErrUnsupportedMessage) = %v, want %v (err: %v)", got, tc.unsupported, err)
			}
		})
	}
}
