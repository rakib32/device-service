//go:build integration

package repository_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/repository"
)

func ptr[T any](v T) *T { return &v }

func newDevice(t *testing.T, name, brand string, state domain.State) *domain.Device {
	t.Helper()
	d, err := domain.NewDevice(name, brand, state)
	if err != nil {
		t.Fatalf("NewDevice: %v", err)
	}
	return d
}

func create(t *testing.T, repo *repository.Devices, name, brand string, state domain.State) *domain.Device {
	t.Helper()
	d := newDevice(t, name, brand, state)
	if err := repo.Create(context.Background(), d); err != nil {
		t.Fatalf("Create: %v", err)
	}
	return d
}

func TestDevices_CreateGetUpdateDelete(t *testing.T) {
	pg.Reset(t)
	ctx := context.Background()
	repo := repository.NewDevices(database)

	d := create(t, repo, "iPhone 16", "Apple", domain.StateAvailable)
	if d.CreatedAt.IsZero() || d.UpdatedAt.IsZero() {
		t.Fatal("Create must fill database timestamps")
	}

	got, err := repo.GetByID(ctx, d.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if got.Name != "iPhone 16" || got.Brand != "Apple" || got.State != domain.StateAvailable || !got.CreatedAt.Equal(d.CreatedAt) {
		t.Fatalf("GetByID = %+v, want %+v", got, d)
	}

	time.Sleep(5 * time.Millisecond)
	got.Name, got.State = "iPhone 16 Pro", domain.StateInUse
	if err := repo.Update(ctx, got); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if !got.CreatedAt.Equal(d.CreatedAt) {
		t.Fatal("Update must not change created_at")
	}
	if !got.UpdatedAt.After(d.UpdatedAt) {
		t.Fatalf("updated_at not bumped: %s -> %s", d.UpdatedAt, got.UpdatedAt)
	}

	reloaded, err := repo.GetByID(ctx, d.ID)
	if err != nil {
		t.Fatalf("GetByID after update: %v", err)
	}
	if reloaded.Name != "iPhone 16 Pro" || reloaded.State != domain.StateInUse {
		t.Fatalf("update not persisted: %+v", reloaded)
	}

	if err := repo.Delete(ctx, d.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := repo.GetByID(ctx, d.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("GetByID after delete: err = %v, want ErrNotFound", err)
	}
}

func TestDevices_NotFound(t *testing.T) {
	pg.Reset(t)
	ctx := context.Background()
	repo := repository.NewDevices(database)
	missing := uuid.New()

	if _, err := repo.GetByID(ctx, missing); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("GetByID: err = %v, want ErrNotFound", err)
	}
	if err := repo.Update(ctx, &domain.Device{ID: missing, Name: "n", Brand: "b", State: domain.StateAvailable}); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("Update: err = %v, want ErrNotFound", err)
	}
	if err := repo.Delete(ctx, missing); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("Delete: err = %v, want ErrNotFound", err)
	}
	err := database.WithinTx(ctx, func(ctx context.Context) error {
		_, err := repo.GetByIDForUpdate(ctx, missing)
		return err
	})
	if !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("GetByIDForUpdate: err = %v, want ErrNotFound", err)
	}
}

func TestDevices_CheckConstraintMapsToValidation(t *testing.T) {
	pg.Reset(t)
	repo := repository.NewDevices(database)
	// Bypass domain validation to prove the database guards too.
	d := &domain.Device{ID: uuid.New(), Name: "", Brand: "b", State: domain.StateAvailable}
	if err := repo.Create(context.Background(), d); !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("err = %v, want ErrValidation", err)
	}
}

func TestDevices_CreatedAtIsImmutableInDatabase(t *testing.T) {
	pg.Reset(t)
	d := create(t, repository.NewDevices(database), "n", "b", domain.StateAvailable)

	err := pg.TryExec(context.Background(), `UPDATE devices SET created_at = now() - interval '1 day' WHERE id = $1`, d.ID)
	if err == nil {
		t.Fatal("trigger must reject created_at updates")
	}
}

func TestDevices_GetByIDForUpdate(t *testing.T) {
	pg.Reset(t)
	ctx := context.Background()
	repo := repository.NewDevices(database)
	d := create(t, repo, "n", "b", domain.StateAvailable)

	t.Run("requires transaction", func(t *testing.T) {
		if _, err := repo.GetByIDForUpdate(ctx, d.ID); err == nil {
			t.Fatal("expected error outside a transaction")
		}
	})

	t.Run("locks the row until commit", func(t *testing.T) {
		locked := make(chan struct{})
		release := make(chan struct{})
		holder := make(chan error, 1)
		go func() {
			holder <- database.WithinTx(ctx, func(ctx context.Context) error {
				if _, err := repo.GetByIDForUpdate(ctx, d.ID); err != nil {
					return err
				}
				close(locked)
				<-release
				return nil
			})
		}()
		<-locked

		err := database.WithinTx(ctx, func(ctx context.Context) error {
			// A second locker must not get the row while the first holds it.
			lockCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			_, err := repo.GetByIDForUpdate(lockCtx, d.ID)
			return err
		})
		if err == nil {
			t.Fatal("second FOR UPDATE should block while the row is locked")
		}

		close(release)
		if err := <-holder; err != nil {
			t.Fatalf("holder tx: %v", err)
		}
		err = database.WithinTx(ctx, func(ctx context.Context) error {
			_, err := repo.GetByIDForUpdate(ctx, d.ID)
			return err
		})
		if err != nil {
			t.Fatalf("lock should be free after commit: %v", err)
		}
	})
}

// seedSameInstant inserts n devices in one transaction, so they share the
// same created_at (now() is fixed per transaction) and only the id breaks ties.
func seedSameInstant(t *testing.T, repo *repository.Devices, n int, brand string, state domain.State) map[uuid.UUID]bool {
	t.Helper()
	ids := make(map[uuid.UUID]bool, n)
	err := database.WithinTx(context.Background(), func(ctx context.Context) error {
		for i := 0; i < n; i++ {
			d := newDevice(t, fmt.Sprintf("dev-%d", i), brand, state)
			if err := repo.Create(ctx, d); err != nil {
				return err
			}
			ids[d.ID] = true
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	return ids
}

func collectPages(t *testing.T, repo *repository.Devices, f domain.ListFilter) (all []domain.Device, pages int) {
	t.Helper()
	for {
		if err := f.Normalize(); err != nil {
			t.Fatalf("Normalize: %v", err)
		}
		page, err := repo.List(context.Background(), f)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		pages++
		all = append(all, page.Items...)
		if page.Next == nil {
			return all, pages
		}
		if len(page.Items) != f.Limit {
			t.Fatalf("non-final page has %d items, want %d", len(page.Items), f.Limit)
		}
		// Round-trip through the opaque token like a real client.
		next, err := domain.DecodeCursor(page.Next.Encode())
		if err != nil {
			t.Fatalf("DecodeCursor: %v", err)
		}
		f.After = &next
		if pages > 100 {
			t.Fatal("pagination does not terminate")
		}
	}
}

func assertOrdered(t *testing.T, items []domain.Device) {
	t.Helper()
	for i := 1; i < len(items); i++ {
		prev, cur := items[i-1], items[i]
		if cur.CreatedAt.After(prev.CreatedAt) ||
			(cur.CreatedAt.Equal(prev.CreatedAt) && cur.ID.String() > prev.ID.String()) {
			t.Fatalf("items %d and %d out of (created_at, id) DESC order", i-1, i)
		}
	}
}

func TestDevices_List_KeysetPagination(t *testing.T) {
	pg.Reset(t)
	repo := repository.NewDevices(database)

	// 7 rows tied on created_at plus 4 rows at distinct later instants.
	want := seedSameInstant(t, repo, 7, "Acme", domain.StateAvailable)
	for i := 0; i < 4; i++ {
		time.Sleep(2 * time.Millisecond)
		want[create(t, repo, fmt.Sprintf("late-%d", i), "Acme", domain.StateInactive).ID] = true
	}

	for _, limit := range []int{1, 3, 4, 11, 50} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			items, pages := collectPages(t, repo, domain.ListFilter{Limit: limit})
			if len(items) != len(want) {
				t.Fatalf("got %d items across %d pages, want %d", len(items), pages, len(want))
			}
			seen := map[uuid.UUID]bool{}
			for _, d := range items {
				if seen[d.ID] {
					t.Fatalf("duplicate %s across pages", d.ID)
				}
				if !want[d.ID] {
					t.Fatalf("unexpected device %s", d.ID)
				}
				seen[d.ID] = true
			}
			assertOrdered(t, items)
			wantPages := (len(want) + limit - 1) / limit
			if pages != wantPages {
				t.Fatalf("pages = %d, want %d", pages, wantPages)
			}
		})
	}
}

func TestDevices_List_Filters(t *testing.T) {
	pg.Reset(t)
	repo := repository.NewDevices(database)
	create(t, repo, "a1", "Apple", domain.StateAvailable)
	create(t, repo, "a2", "APPLE", domain.StateInUse)
	create(t, repo, "a3", "apple", domain.StateInUse)
	create(t, repo, "s1", "Samsung", domain.StateInUse)
	create(t, repo, "s2", "Samsung", domain.StateInactive)

	tests := []struct {
		name   string
		filter domain.ListFilter
		want   []string
	}{
		{name: "all", filter: domain.ListFilter{}, want: []string{"s2", "s1", "a3", "a2", "a1"}},
		{name: "brand case-insensitive", filter: domain.ListFilter{Brand: ptr("aPpLe")}, want: []string{"a3", "a2", "a1"}},
		{name: "state", filter: domain.ListFilter{State: ptr(domain.StateInUse)}, want: []string{"s1", "a3", "a2"}},
		{name: "brand and state", filter: domain.ListFilter{Brand: ptr("apple"), State: ptr(domain.StateInUse)}, want: []string{"a3", "a2"}},
		{name: "no match", filter: domain.ListFilter{Brand: ptr("Nokia")}, want: []string{}},
		{name: "paged brand and state", filter: domain.ListFilter{Brand: ptr("APPLE"), State: ptr(domain.StateInUse), Limit: 1}, want: []string{"a3", "a2"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			items, _ := collectPages(t, repo, tc.filter)
			got := make([]string, 0, len(items))
			for _, d := range items {
				got = append(got, d.Name)
			}
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("names = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDevices_List_EmptyAndLastPage(t *testing.T) {
	pg.Reset(t)
	repo := repository.NewDevices(database)

	page, err := repo.List(context.Background(), domain.ListFilter{Limit: 10})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if page.Items == nil || len(page.Items) != 0 || page.Next != nil {
		t.Fatalf("empty table: got %+v, want empty non-nil items and no cursor", page)
	}

	create(t, repo, "x", "y", domain.StateAvailable)
	create(t, repo, "z", "y", domain.StateAvailable)
	page, err = repo.List(context.Background(), domain.ListFilter{Limit: 2})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Items) != 2 || page.Next != nil {
		t.Fatalf("exact-fit page must not have a next cursor: %+v", page)
	}

	// Zero limit falls back to the default page size.
	page, err = repo.List(context.Background(), domain.ListFilter{})
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("default limit: %+v, %v", page, err)
	}
}
