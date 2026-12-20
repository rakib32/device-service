package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/service"
	"github.com/rakib/device-service/internal/service/mocks"
)

type fixture struct {
	repo       *mocks.MockDevicesRepository
	outbox     *mocks.MockOutboxWriter
	txr        *mocks.MockTransactioner
	dispatcher *mocks.MockDispatcher
	svc        *service.Devices

	// committed is set when the transaction function returned nil, mimicking
	// a commit; a failing function rolls back.
	committed bool
}

func newFixture() *fixture {
	f := &fixture{
		repo:       &mocks.MockDevicesRepository{},
		outbox:     &mocks.MockOutboxWriter{},
		dispatcher: &mocks.MockDispatcher{},
	}
	f.txr = &mocks.MockTransactioner{
		WithinTxFunc: func(ctx context.Context, fn func(context.Context) error) error {
			err := fn(ctx)
			f.committed = err == nil
			return err
		},
	}
	f.dispatcher.WakeFunc = func() {
		if !f.committed {
			panic("dispatcher woken before commit")
		}
	}
	f.svc = service.NewDevices(service.DevicesDeps{
		DevicesRepo: f.repo,
		Outbox:      f.outbox,
		Txr:         f.txr,
		Dispatcher:  f.dispatcher,
	})
	return f
}

// stored makes GetByIDForUpdate return a copy of d.
func (f *fixture) stored(d domain.Device) {
	f.repo.GetByIDForUpdateFunc = func(_ context.Context, id uuid.UUID) (*domain.Device, error) {
		if id != d.ID {
			return nil, domain.ErrNotFound
		}
		c := d
		return &c, nil
	}
}

func device(state domain.State) domain.Device {
	return domain.Device{
		ID:        uuid.New(),
		Name:      "Pixel 9",
		Brand:     "Google",
		State:     state,
		CreatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func ptr[T any](v T) *T { return &v }

func TestDevices_Create(t *testing.T) {
	t.Run("stores a valid device with default state", func(t *testing.T) {
		f := newFixture()
		d, err := f.svc.Create(context.Background(), service.CreateDeviceInput{Name: " Pixel 9 ", Brand: "Google"})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if d.Name != "Pixel 9" || d.State != domain.StateAvailable || d.ID == uuid.Nil {
			t.Errorf("device = %+v", d)
		}
		calls := f.repo.CreateCalls()
		if len(calls) != 1 || calls[0].D != d {
			t.Fatalf("Create calls = %+v", calls)
		}
		if len(f.dispatcher.WakeCalls()) != 0 {
			t.Error("creation must not notify")
		}
	})

	t.Run("rejects invalid input without touching the repository", func(t *testing.T) {
		f := newFixture()
		_, err := f.svc.Create(context.Background(), service.CreateDeviceInput{Name: "", Brand: "Google"})
		if !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("err = %v, want ErrValidation", err)
		}
		if len(f.repo.CreateCalls()) != 0 {
			t.Error("repository called for invalid input")
		}
	})

	t.Run("wraps repository errors", func(t *testing.T) {
		f := newFixture()
		boom := errors.New("boom")
		f.repo.CreateFunc = func(context.Context, *domain.Device) error { return boom }
		if _, err := f.svc.Create(context.Background(), service.CreateDeviceInput{Name: "a", Brand: "b"}); !errors.Is(err, boom) {
			t.Fatalf("err = %v, want %v", err, boom)
		}
	})
}

func TestDevices_Get(t *testing.T) {
	f := newFixture()
	want := device(domain.StateAvailable)
	f.repo.GetByIDFunc = func(_ context.Context, id uuid.UUID) (*domain.Device, error) {
		if id == want.ID {
			return &want, nil
		}
		return nil, domain.ErrNotFound
	}

	got, err := f.svc.Get(context.Background(), want.ID)
	if err != nil || got.ID != want.ID {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	if _, err := f.svc.Get(context.Background(), uuid.New()); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Get(missing) err = %v, want ErrNotFound", err)
	}
}

func TestDevices_List(t *testing.T) {
	t.Run("normalizes the filter", func(t *testing.T) {
		f := newFixture()
		want := domain.Page{Items: []domain.Device{device(domain.StateAvailable)}}
		f.repo.ListFunc = func(context.Context, domain.ListFilter) (domain.Page, error) { return want, nil }

		page, err := f.svc.List(context.Background(), domain.ListFilter{Brand: ptr("  ")})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(page.Items) != 1 {
			t.Errorf("items = %d", len(page.Items))
		}
		got := f.repo.ListCalls()[0].F
		if got.Limit != domain.DefaultPageSize || got.Brand != nil {
			t.Errorf("filter passed to repository = %+v", got)
		}
	})

	t.Run("rejects an invalid filter", func(t *testing.T) {
		f := newFixture()
		_, err := f.svc.List(context.Background(), domain.ListFilter{Limit: domain.MaxPageSize + 1})
		if !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("err = %v, want ErrValidation", err)
		}
		if len(f.repo.ListCalls()) != 0 {
			t.Error("repository called for invalid filter")
		}
	})

	t.Run("wraps repository errors", func(t *testing.T) {
		f := newFixture()
		boom := errors.New("boom")
		f.repo.ListFunc = func(context.Context, domain.ListFilter) (domain.Page, error) { return domain.Page{}, boom }
		if _, err := f.svc.List(context.Background(), domain.ListFilter{}); !errors.Is(err, boom) {
			t.Fatalf("err = %v, want %v", err, boom)
		}
	})
}

func TestDevices_Update(t *testing.T) {
	t.Run("state change writes the outbox in the tx and wakes after commit", func(t *testing.T) {
		f := newFixture()
		d := device(domain.StateAvailable)
		f.stored(d)
		f.outbox.InsertFunc = func(_ context.Context, evt domain.StateChangedEvent) (domain.StateChangedEvent, error) {
			if f.committed {
				t.Error("outbox written outside the transaction")
			}
			evt.ID = 1
			return evt, nil
		}

		got, err := f.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{State: ptr(domain.StateInUse)})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if got.State != domain.StateInUse {
			t.Errorf("state = %s", got.State)
		}
		if n := len(f.repo.UpdateCalls()); n != 1 {
			t.Errorf("repository Update calls = %d, want 1", n)
		}
		inserts := f.outbox.InsertCalls()
		if len(inserts) != 1 {
			t.Fatalf("outbox inserts = %d, want 1", len(inserts))
		}
		if e := inserts[0].Evt; e.DeviceID != d.ID || e.PreviousState != domain.StateAvailable || e.NewState != domain.StateInUse {
			t.Errorf("event = %+v", e)
		}
		if len(f.dispatcher.WakeCalls()) != 1 {
			t.Error("dispatcher not woken")
		}
	})

	t.Run("name change without state change emits nothing", func(t *testing.T) {
		f := newFixture()
		d := device(domain.StateAvailable)
		f.stored(d)

		got, err := f.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{Name: ptr("Pixel 10"), State: ptr(domain.StateAvailable)})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if got.Name != "Pixel 10" || len(f.repo.UpdateCalls()) != 1 {
			t.Errorf("device = %+v, update calls = %d", got, len(f.repo.UpdateCalls()))
		}
		if len(f.outbox.InsertCalls()) != 0 || len(f.dispatcher.WakeCalls()) != 0 {
			t.Error("non-state change must not notify")
		}
	})

	t.Run("unchanged values skip the write", func(t *testing.T) {
		f := newFixture()
		d := device(domain.StateInUse)
		f.stored(d)

		// Same name and brand are allowed even while in use.
		got, err := f.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{Name: ptr(d.Name), Brand: ptr(d.Brand), State: ptr(d.State)})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if got.ID != d.ID {
			t.Errorf("device = %+v", got)
		}
		if len(f.repo.UpdateCalls()) != 0 || len(f.outbox.InsertCalls()) != 0 || len(f.dispatcher.WakeCalls()) != 0 {
			t.Error("no-op update must not write or notify")
		}
	})

	t.Run("in-use device rejects name changes", func(t *testing.T) {
		f := newFixture()
		d := device(domain.StateInUse)
		f.stored(d)

		_, err := f.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{Name: ptr("Other"), State: ptr(domain.StateAvailable)})
		if !errors.Is(err, domain.ErrDeviceInUse) {
			t.Fatalf("err = %v, want ErrDeviceInUse", err)
		}
		if len(f.repo.UpdateCalls()) != 0 || len(f.outbox.InsertCalls()) != 0 || len(f.dispatcher.WakeCalls()) != 0 {
			t.Error("rejected update must not write or notify")
		}
	})

	t.Run("validation error", func(t *testing.T) {
		f := newFixture()
		d := device(domain.StateAvailable)
		f.stored(d)
		if _, err := f.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{}); !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("err = %v, want ErrValidation", err)
		}
	})

	t.Run("missing device", func(t *testing.T) {
		f := newFixture()
		f.stored(device(domain.StateAvailable))
		if _, err := f.svc.Update(context.Background(), uuid.New(), domain.DeviceUpdate{State: ptr(domain.StateInactive)}); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("failures roll back and do not notify", func(t *testing.T) {
		boom := errors.New("boom")
		for name, setup := range map[string]func(f *fixture){
			"update": func(f *fixture) {
				f.repo.UpdateFunc = func(context.Context, *domain.Device) error { return boom }
			},
			"outbox": func(f *fixture) {
				f.outbox.InsertFunc = func(context.Context, domain.StateChangedEvent) (domain.StateChangedEvent, error) {
					return domain.StateChangedEvent{}, boom
				}
			},
			"commit": func(f *fixture) {
				f.txr.WithinTxFunc = func(ctx context.Context, fn func(context.Context) error) error {
					if err := fn(ctx); err != nil {
						return err
					}
					return boom
				}
			},
		} {
			t.Run(name, func(t *testing.T) {
				f := newFixture()
				d := device(domain.StateAvailable)
				f.stored(d)
				setup(f)
				if _, err := f.svc.Update(context.Background(), d.ID, domain.DeviceUpdate{State: ptr(domain.StateInactive)}); !errors.Is(err, boom) {
					t.Fatalf("err = %v, want %v", err, boom)
				}
				if len(f.dispatcher.WakeCalls()) != 0 {
					t.Error("dispatcher woken although the transaction failed")
				}
			})
		}
	})
}

func TestDevices_Delete(t *testing.T) {
	t.Run("deletes an available device", func(t *testing.T) {
		f := newFixture()
		d := device(domain.StateAvailable)
		f.stored(d)
		if err := f.svc.Delete(context.Background(), d.ID); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if calls := f.repo.DeleteCalls(); len(calls) != 1 || calls[0].ID != d.ID {
			t.Fatalf("Delete calls = %+v", calls)
		}
	})

	t.Run("refuses an in-use device", func(t *testing.T) {
		f := newFixture()
		d := device(domain.StateInUse)
		f.stored(d)
		if err := f.svc.Delete(context.Background(), d.ID); !errors.Is(err, domain.ErrDeviceInUse) {
			t.Fatalf("err = %v, want ErrDeviceInUse", err)
		}
		if len(f.repo.DeleteCalls()) != 0 {
			t.Error("in-use device deleted")
		}
	})

	t.Run("missing device", func(t *testing.T) {
		f := newFixture()
		f.stored(device(domain.StateAvailable))
		if err := f.svc.Delete(context.Background(), uuid.New()); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})
}
