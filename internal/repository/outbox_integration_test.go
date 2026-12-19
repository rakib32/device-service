//go:build integration

package repository_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/repository"
)

func insertEvents(t *testing.T, repo *repository.Outbox, n int) []domain.StateChangedEvent {
	t.Helper()
	var out []domain.StateChangedEvent
	err := database.WithinTx(context.Background(), func(ctx context.Context) error {
		for i := 0; i < n; i++ {
			evt, err := repo.Insert(ctx, domain.NewStateChangedEvent(uuid.New(),
				domain.Transition{From: domain.StateAvailable, To: domain.StateInUse}))
			if err != nil {
				return err
			}
			out = append(out, evt)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("insert events: %v", err)
	}
	return out
}

func claim(t *testing.T, repo *repository.Outbox, limit int) []domain.StateChangedEvent {
	t.Helper()
	var got []domain.StateChangedEvent
	err := database.WithinTx(context.Background(), func(ctx context.Context) error {
		var err error
		got, err = repo.ClaimUnpublished(ctx, limit)
		return err
	})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	return got
}

func TestOutbox_RequiresTransaction(t *testing.T) {
	ctx := context.Background()
	repo := repository.NewOutbox(database)

	if _, err := repo.Insert(ctx, domain.StateChangedEvent{DeviceID: uuid.New(), PreviousState: domain.StateAvailable, NewState: domain.StateInUse}); err == nil {
		t.Error("Insert outside a transaction must fail")
	}
	if _, err := repo.TryLock(ctx); err == nil {
		t.Error("TryLock outside a transaction must fail")
	}
	if _, err := repo.ClaimUnpublished(ctx, 10); err == nil {
		t.Error("ClaimUnpublished outside a transaction must fail")
	}
}

func TestOutbox_InsertClaimMarkCleanup(t *testing.T) {
	pg.Reset(t)
	ctx := context.Background()
	repo := repository.NewOutbox(database)

	inserted := insertEvents(t, repo, 3)
	for i, evt := range inserted {
		if evt.ID == 0 || evt.OccurredAt.IsZero() {
			t.Fatalf("event %d missing database-assigned fields: %+v", i, evt)
		}
		if i > 0 && evt.ID <= inserted[i-1].ID {
			t.Fatal("outbox ids must increase")
		}
	}

	got := claim(t, repo, 10)
	if len(got) != 3 {
		t.Fatalf("claimed %d, want 3", len(got))
	}
	for i := range got {
		if got[i] != inserted[i] {
			t.Fatalf("claim[%d] = %+v, want %+v (oldest first)", i, got[i], inserted[i])
		}
	}

	if err := repo.MarkPublished(ctx, []int64{got[0].ID, got[1].ID}); err != nil {
		t.Fatalf("MarkPublished: %v", err)
	}
	if err := repo.MarkPublished(ctx, nil); err != nil {
		t.Fatalf("MarkPublished(nil): %v", err)
	}
	if left := claim(t, repo, 10); len(left) != 1 || left[0].ID != got[2].ID {
		t.Fatalf("after mark, unpublished = %+v, want only id %d", left, got[2].ID)
	}

	// Nothing is old enough yet.
	if n, err := repo.DeletePublishedBefore(ctx, time.Now().Add(-time.Hour)); err != nil || n != 0 {
		t.Fatalf("cleanup with old cutoff: n=%d err=%v", n, err)
	}
	// Published rows go; the unpublished one stays.
	if n, err := repo.DeletePublishedBefore(ctx, time.Now().Add(time.Hour)); err != nil || n != 2 {
		t.Fatalf("cleanup: n=%d err=%v, want 2", n, err)
	}
	if left := claim(t, repo, 10); len(left) != 1 {
		t.Fatalf("unpublished row must survive cleanup, got %d", len(left))
	}
}

func TestOutbox_InsertRolledBackWithTransaction(t *testing.T) {
	pg.Reset(t)
	repo := repository.NewOutbox(database)
	boom := errors.New("device update failed")

	err := database.WithinTx(context.Background(), func(ctx context.Context) error {
		if _, err := repo.Insert(ctx, domain.NewStateChangedEvent(uuid.New(),
			domain.Transition{From: domain.StateInUse, To: domain.StateInactive})); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if got := claim(t, repo, 10); len(got) != 0 {
		t.Fatalf("event must not exist after rollback, got %d", len(got))
	}
}

// holdTx runs fn in a transaction in the background and keeps it open until
// the returned release func is called.
func holdTx(t *testing.T, fn func(ctx context.Context) error) (release func()) {
	t.Helper()
	ready := make(chan error, 1)
	done := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		finished <- database.WithinTx(context.Background(), func(ctx context.Context) error {
			err := fn(ctx)
			ready <- err
			if err != nil {
				return err
			}
			<-done
			return nil
		})
	}()
	if err := <-ready; err != nil {
		t.Fatalf("holder: %v", err)
	}
	return func() {
		close(done)
		if err := <-finished; err != nil {
			t.Fatalf("holder commit: %v", err)
		}
	}
}

func TestOutbox_TryLockIsExclusiveAcrossTransactions(t *testing.T) {
	repo := repository.NewOutbox(database)

	release := holdTx(t, func(ctx context.Context) error {
		ok, err := repo.TryLock(ctx)
		if err == nil && !ok {
			return errors.New("first relay should get the lock")
		}
		return err
	})

	var second bool
	err := database.WithinTx(context.Background(), func(ctx context.Context) error {
		var err error
		second, err = repo.TryLock(ctx)
		return err
	})
	if err != nil || second {
		t.Fatalf("second relay: acquired=%v err=%v, want false", second, err)
	}

	release()
	err = database.WithinTx(context.Background(), func(ctx context.Context) error {
		var err error
		second, err = repo.TryLock(ctx)
		return err
	})
	if err != nil || !second {
		t.Fatalf("after release: acquired=%v err=%v, want true", second, err)
	}
}

func TestOutbox_ClaimSkipsLockedRows(t *testing.T) {
	pg.Reset(t)
	repo := repository.NewOutbox(database)
	events := insertEvents(t, repo, 3)

	release := holdTx(t, func(ctx context.Context) error {
		got, err := repo.ClaimUnpublished(ctx, 2)
		if err == nil && len(got) != 2 {
			return errors.New("first claimer should get 2 rows")
		}
		return err
	})
	defer release()

	got := claim(t, repo, 10)
	if len(got) != 1 || got[0].ID != events[2].ID {
		t.Fatalf("second claimer got %+v, want only the unlocked row %d", got, events[2].ID)
	}
}
