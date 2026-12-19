package domain

import (
	"time"

	"github.com/google/uuid"
)

// StateChangedEvent records a committed state change of a device.
//
// ID is the outbox sequence number. It increases monotonically and lets
// subscribers de-duplicate at-least-once deliveries.
type StateChangedEvent struct {
	ID            int64
	DeviceID      uuid.UUID
	PreviousState State
	NewState      State
	OccurredAt    time.Time
}

// NewStateChangedEvent builds the event for a transition of device id.
// ID and OccurredAt are assigned when the event is persisted.
func NewStateChangedEvent(deviceID uuid.UUID, tr Transition) StateChangedEvent {
	return StateChangedEvent{
		DeviceID:      deviceID,
		PreviousState: tr.From,
		NewState:      tr.To,
	}
}
