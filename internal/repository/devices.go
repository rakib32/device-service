package repository

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/attribute"

	"github.com/rakib/device-service/internal/db"
	"github.com/rakib/device-service/internal/db/sqlc"
	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/telemetry"
)

// firstPage is a cursor that sorts after every real row in
// (created_at DESC, id DESC) order, so the first page uses the same
// index-friendly keyset predicate as every following page.
var firstPage = domain.Cursor{
	CreatedAt: time.Date(9999, time.December, 31, 23, 59, 59, 0, time.UTC),
	ID:        uuid.Max,
}

// Devices handles database operations for devices.
type Devices struct {
	db *db.DB
}

// NewDevices creates a new devices repository.
func NewDevices(database *db.DB) *Devices {
	return &Devices{db: database}
}

// Create inserts d and fills in the database-assigned timestamps.
func (r *Devices) Create(ctx context.Context, d *domain.Device) (err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesRepository.Create",
		dbSystem, attribute.String("device.id", d.ID.String()))
	defer telemetry.EndSpan(span, &err)

	row, err := r.db.Queries(ctx).CreateDevice(ctx, sqlc.CreateDeviceParams{
		ID:    d.ID,
		Name:  d.Name,
		Brand: d.Brand,
		State: sqlc.DeviceState(d.State),
	})
	if err != nil {
		return mapError(err, "failed to insert device")
	}
	*d = toDomainDevice(row)
	return nil
}

// GetByID fetches a device by ID. It returns domain.ErrNotFound if absent.
func (r *Devices) GetByID(ctx context.Context, id uuid.UUID) (d *domain.Device, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesRepository.GetByID",
		dbSystem, attribute.String("device.id", id.String()))
	defer telemetry.EndSpan(span, &err)

	row, err := r.db.Queries(ctx).GetDevice(ctx, id)
	if err != nil {
		return nil, mapError(err, "failed to get device")
	}
	dev := toDomainDevice(row)
	return &dev, nil
}

// GetByIDForUpdate fetches a device and locks its row until the surrounding
// transaction ends. It must be called within db.WithinTx.
func (r *Devices) GetByIDForUpdate(ctx context.Context, id uuid.UUID) (d *domain.Device, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesRepository.GetByIDForUpdate",
		dbSystem, attribute.String("device.id", id.String()))
	defer telemetry.EndSpan(span, &err)

	if !db.InTx(ctx) {
		return nil, errors.Wrap(errNotInTx, "failed to lock device")
	}
	row, err := r.db.Queries(ctx).GetDeviceForUpdate(ctx, id)
	if err != nil {
		return nil, mapError(err, "failed to lock device")
	}
	dev := toDomainDevice(row)
	return &dev, nil
}

// Update persists name, brand and state of d and refreshes its timestamps
// from the database. created_at is never written.
func (r *Devices) Update(ctx context.Context, d *domain.Device) (err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesRepository.Update",
		dbSystem, attribute.String("device.id", d.ID.String()))
	defer telemetry.EndSpan(span, &err)

	row, err := r.db.Queries(ctx).UpdateDevice(ctx, sqlc.UpdateDeviceParams{
		ID:    d.ID,
		Name:  d.Name,
		Brand: d.Brand,
		State: sqlc.DeviceState(d.State),
	})
	if err != nil {
		return mapError(err, "failed to update device")
	}
	*d = toDomainDevice(row)
	return nil
}

// Delete removes a device. It returns domain.ErrNotFound if absent.
func (r *Devices) Delete(ctx context.Context, id uuid.UUID) (err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesRepository.Delete",
		dbSystem, attribute.String("device.id", id.String()))
	defer telemetry.EndSpan(span, &err)

	n, err := r.db.Queries(ctx).DeleteDevice(ctx, id)
	if err != nil {
		return mapError(err, "failed to delete device")
	}
	if n == 0 {
		return errors.Wrap(domain.ErrNotFound, "failed to delete device")
	}
	return nil
}

// List returns one page of devices ordered newest first, using keyset
// pagination. f is expected to be normalized (see domain.ListFilter.Normalize).
func (r *Devices) List(ctx context.Context, f domain.ListFilter) (page domain.Page, err error) {
	ctx, span := telemetry.StartSpan(ctx, tracerScope, "DevicesRepository.List",
		dbSystem,
		attribute.Bool("filter.brand", f.Brand != nil),
		attribute.Bool("filter.state", f.State != nil),
		attribute.Bool("cursor", f.After != nil),
		attribute.Int("limit", f.Limit),
	)
	defer telemetry.EndSpan(span, &err)

	limit := f.Limit
	if limit <= 0 {
		limit = domain.DefaultPageSize
	}
	after := firstPage
	if f.After != nil {
		after = *f.After
	}
	// Fetch one extra row to learn whether another page exists.
	rowLimit := toInt32(limit + 1)

	q := r.db.Queries(ctx)
	var rows []sqlc.Device
	switch {
	case f.Brand != nil && f.State != nil:
		rows, err = q.ListDevicesByBrandAndState(ctx, sqlc.ListDevicesByBrandAndStateParams{
			Brand: *f.Brand, State: sqlc.DeviceState(*f.State),
			CursorCreatedAt: after.CreatedAt, CursorID: after.ID, RowLimit: rowLimit,
		})
	case f.Brand != nil:
		rows, err = q.ListDevicesByBrand(ctx, sqlc.ListDevicesByBrandParams{
			Brand:           *f.Brand,
			CursorCreatedAt: after.CreatedAt, CursorID: after.ID, RowLimit: rowLimit,
		})
	case f.State != nil:
		rows, err = q.ListDevicesByState(ctx, sqlc.ListDevicesByStateParams{
			State:           sqlc.DeviceState(*f.State),
			CursorCreatedAt: after.CreatedAt, CursorID: after.ID, RowLimit: rowLimit,
		})
	default:
		rows, err = q.ListDevices(ctx, sqlc.ListDevicesParams{
			CursorCreatedAt: after.CreatedAt, CursorID: after.ID, RowLimit: rowLimit,
		})
	}
	if err != nil {
		return domain.Page{}, mapError(err, "failed to list devices")
	}

	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}
	page.Items = make([]domain.Device, 0, len(rows))
	for _, row := range rows {
		page.Items = append(page.Items, toDomainDevice(row))
	}
	if hasMore {
		next := domain.CursorAfter(page.Items[len(page.Items)-1])
		page.Next = &next
	}
	return page, nil
}

func toDomainDevice(row sqlc.Device) domain.Device {
	return domain.Device{
		ID:        row.ID,
		Name:      row.Name,
		Brand:     row.Brand,
		State:     domain.State(row.State),
		CreatedAt: row.CreatedAt,
		UpdatedAt: row.UpdatedAt,
	}
}
