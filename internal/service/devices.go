// Package service implements the device use-cases: transaction boundaries,
// business-rule enforcement via the domain model, and the transactional
// outbox write that drives state change notifications.
package service

import (
	"context"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/attribute"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/telemetry"
)

const tracerScope = "github.com/rakib/device-service/internal/service"

//go:generate moq -pkg mocks -rm -stub -skip-ensure -out ./mocks/devices_repository.go . DevicesRepository:MockDevicesRepository
//go:generate moq -pkg mocks -rm -stub -skip-ensure -out ./mocks/outbox_writer.go . OutboxWriter:MockOutboxWriter
//go:generate moq -pkg mocks -rm -stub -skip-ensure -out ./mocks/transactioner.go . Transactioner:MockTransactioner
//go:generate moq -pkg mocks -rm -stub -skip-ensure -out ./mocks/dispatcher.go . Dispatcher:MockDispatcher

// DevicesRepository persists devices.
type DevicesRepository interface {
	Create(ctx context.Context, d *domain.Device) error
	GetByID(ctx context.Context, id uuid.UUID) (*domain.Device, error)
	// GetByIDForUpdate reads and row-locks a device; it must run in a transaction.
	GetByIDForUpdate(ctx context.Context, id uuid.UUID) (*domain.Device, error)
	Update(ctx context.Context, d *domain.Device) error
	Delete(ctx context.Context, id uuid.UUID) error
	List(ctx context.Context, f domain.ListFilter) (domain.Page, error)
}

// OutboxWriter records state change events in the transactional outbox.
type OutboxWriter interface {
	Insert(ctx context.Context, evt domain.StateChangedEvent) (domain.StateChangedEvent, error)
}

// Transactioner runs fn in a database transaction carried by its context.
type Transactioner interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}

// Dispatcher is told when new outbox events have been committed. Wake must
// not block; the dispatcher also polls, so a missed hint only adds latency.
type Dispatcher interface {
	Wake()
}

// DevicesDeps holds the dependencies of Devices.
type DevicesDeps struct {
	DevicesRepo DevicesRepository
	Outbox      OutboxWriter
	Txr         Transactioner
	Dispatcher  Dispatcher
}

// Devices implements the device use-cases.
type Devices struct {
	devicesRepo DevicesRepository
	outbox      OutboxWriter
	txr         Transactioner
	dispatcher  Dispatcher
}

// NewDevices creates the devices service.
func NewDevices(deps DevicesDeps) *Devices {
	return &Devices{
		devicesRepo: deps.DevicesRepo,
		outbox:      deps.Outbox,
		txr:         deps.Txr,
		dispatcher:  deps.Dispatcher,
	}
}

// CreateDeviceInput is the data for a new device. An empty State means
// domain.StateAvailable.
type CreateDeviceInput struct {
	Name  string
	Brand string
	State domain.State
}

// Create validates and stores a new device. Creation is not a state change,
// so no notification is emitted.
func (s *Devices) Create(ctx context.Context, in CreateDeviceInput) (d *domain.Device, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesService.Create")
	defer telemetry.EndSpan(span, &err)

	d, err = domain.NewDevice(in.Name, in.Brand, in.State)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String("device.id", d.ID.String()))
	if err := s.devicesRepo.Create(ctx, d); err != nil {
		return nil, errors.Wrap(err, "failed to create device")
	}
	return d, nil
}

// Get returns one device.
func (s *Devices) Get(ctx context.Context, id uuid.UUID) (d *domain.Device, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesService.Get",
		attribute.String("device.id", id.String()))
	defer telemetry.EndSpan(span, &err)

	d, err = s.devicesRepo.GetByID(ctx, id)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get device")
	}
	return d, nil
}

// List returns one keyset page of devices, optionally filtered by brand
// and/or state.
func (s *Devices) List(ctx context.Context, f domain.ListFilter) (page domain.Page, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesService.List")
	defer telemetry.EndSpan(span, &err)

	if err := f.Normalize(); err != nil {
		return domain.Page{}, err
	}
	page, err = s.devicesRepo.List(ctx, f)
	if err != nil {
		return domain.Page{}, errors.Wrap(err, "failed to list devices")
	}
	span.SetAttributes(attribute.Int("count", len(page.Items)))
	return page, nil
}

// Update applies a full or partial update to a device.
//
// The device row is locked for the duration of the transaction, so the
// business rules are checked against its committed state and concurrent
// updates of one device are serialised. When the state changes, the event is
// written to the outbox in the same transaction, and the dispatcher is woken
// only after the commit succeeded.
func (s *Devices) Update(ctx context.Context, id uuid.UUID, u domain.DeviceUpdate) (d *domain.Device, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesService.Update",
		attribute.String("device.id", id.String()))
	defer telemetry.EndSpan(span, &err)

	var stateChanged bool
	err = s.txr.WithinTx(ctx, func(ctx context.Context) error {
		dev, err := s.devicesRepo.GetByIDForUpdate(ctx, id)
		if err != nil {
			return err
		}
		before := *dev
		tr, err := dev.ApplyUpdate(u)
		if err != nil {
			return err
		}
		if dev.Name != before.Name || dev.Brand != before.Brand || dev.State != before.State {
			if err := s.devicesRepo.Update(ctx, dev); err != nil {
				return err
			}
		}
		if tr.Changed() {
			if _, err := s.outbox.Insert(ctx, domain.NewStateChangedEvent(dev.ID, tr)); err != nil {
				return err
			}
			stateChanged = true
			span.SetAttributes(
				attribute.String("device.previous_state", tr.From.String()),
				attribute.String("device.new_state", tr.To.String()),
			)
		}
		d = dev
		return nil
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to update device")
	}
	if stateChanged {
		s.dispatcher.Wake()
	}
	return d, nil
}

// Delete removes a device unless it is in use.
func (s *Devices) Delete(ctx context.Context, id uuid.UUID) (err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesService.Delete",
		attribute.String("device.id", id.String()))
	defer telemetry.EndSpan(span, &err)

	err = s.txr.WithinTx(ctx, func(ctx context.Context) error {
		dev, err := s.devicesRepo.GetByIDForUpdate(ctx, id)
		if err != nil {
			return err
		}
		if err := dev.CanDelete(); err != nil {
			return err
		}
		return s.devicesRepo.Delete(ctx, id)
	})
	if err != nil {
		return errors.Wrap(err, "failed to delete device")
	}
	return nil
}
