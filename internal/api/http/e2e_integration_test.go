//go:build integration

package http_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	api "github.com/rakib/device-service/internal/api/http"
	"github.com/rakib/device-service/internal/db"
	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/notify"
	notifyredis "github.com/rakib/device-service/internal/notify/redis"
	"github.com/rakib/device-service/internal/outbox"
	"github.com/rakib/device-service/internal/repository"
	"github.com/rakib/device-service/internal/service"
	"github.com/rakib/device-service/internal/testutil/pgtest"
	"github.com/rakib/device-service/internal/testutil/redistest"
)

var (
	pg        *pgtest.Postgres
	redisAddr string
)

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	ctx := context.Background()
	var err error
	if pg, err = pgtest.Start(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer pg.Stop()
	r, err := redistest.Start(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer r.Stop()
	redisAddr = r.Addr
	return m.Run()
}

// startReplica wires one service instance the way main does and serves it
// over a real HTTP server. Replicas share only Postgres and Redis.
func startReplica(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	database, err := db.New(ctx, pg.URL, db.Options{MaxConns: 8})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := notifyredis.New(ctx, notifyredis.Options{Addr: redisAddr})
	if err != nil {
		t.Fatal(err)
	}
	hub := notify.NewHub(notify.HubDeps{Subscriber: backend, Logger: quiet})
	outboxRepo := repository.NewOutbox(database)
	relay := outbox.NewRelay(outbox.RelayDeps{
		Store: outboxRepo, Txr: database, Publisher: backend, Logger: quiet,
		PollInterval: 100 * time.Millisecond,
	})
	svc := service.NewDevices(service.DevicesDeps{
		DevicesRepo: repository.NewDevices(database), Outbox: outboxRepo, Txr: database, Dispatcher: relay,
	})
	srv := httptest.NewServer(api.NewServer(api.ServerDeps{
		Logger:          quiet,
		Devices:         svc,
		Events:          hub,
		ReadinessChecks: map[string]api.Checker{"postgres": database, "notify": backend},
	}).Handler())

	var wg sync.WaitGroup
	wg.Go(func() { _ = hub.Run(ctx) })
	wg.Go(func() { _ = relay.Run(ctx) })

	t.Cleanup(func() {
		// Same order as main: end streams, drain HTTP, stop workers, close.
		hub.Close()
		srv.Close()
		cancel()
		wg.Wait()
		_ = backend.Close()
		database.Close()
	})
	return srv.URL
}

type client struct {
	t    *testing.T
	base string
}

func (c client) call(method, path, body string) (int, http.Header, []byte) {
	c.t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, c.base+path, rd)
	if err != nil {
		c.t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, b
}

func (c client) expect(method, path, body string, status int) []byte {
	c.t.Helper()
	code, _, b := c.call(method, path, body)
	if code != status {
		c.t.Fatalf("%s %s: status %d, want %d; body: %s", method, path, code, status, b)
	}
	return b
}

func (c client) create(name, brand, state string) deviceJSON {
	c.t.Helper()
	body := fmt.Sprintf(`{"name":%q,"brand":%q`, name, brand)
	if state != "" {
		body += fmt.Sprintf(`,"state":%q`, state)
	}
	var d deviceJSON
	if err := json.Unmarshal(c.expect(http.MethodPost, "/v1/devices", body+"}", http.StatusCreated), &d); err != nil {
		c.t.Fatal(err)
	}
	return d
}

func (c client) setState(id uuid.UUID, state domain.State) {
	c.t.Helper()
	c.expect(http.MethodPatch, "/v1/devices/"+id.String(), fmt.Sprintf(`{"state":%q}`, state), http.StatusOK)
}

// TestE2E_NotificationsAcrossReplicas: a client subscribed on one replica is
// notified of a change made through another.
func TestE2E_NotificationsAcrossReplicas(t *testing.T) {
	pg.Reset(t)
	a, b := client{t, startReplica(t)}, client{t, startReplica(t)}

	d := a.create("Pixel 9", "Google", "")
	onA := openStream(t, a.base+"/v1/devices/"+d.ID.String()+"/events")
	onB := openStream(t, b.base+"/v1/devices/"+d.ID.String()+"/events")
	inactiveOnB := openStream(t, b.base+"/v1/devices/"+d.ID.String()+"/events?states=inactive")
	for _, s := range []*sseStream{onA, onB, inactiveOnB} {
		s.next(t) // subscribed
	}

	b.setState(d.ID, domain.StateInUse)
	// Rejected and non-state changes emit nothing.
	b.expect(http.MethodPatch, "/v1/devices/"+d.ID.String(), `{"name":"Renamed"}`, http.StatusConflict)
	a.expect(http.MethodPut, "/v1/devices/"+d.ID.String(), `{"name":"Pixel 9","brand":"Google","state":"in-use"}`, http.StatusOK)
	a.setState(d.ID, domain.StateInactive)

	for name, s := range map[string]*sseStream{"replica A": onA, "replica B": onB} {
		e1, e2 := s.next(t), s.next(t)
		expectE2EEvent(t, name, e1, d.ID, domain.StateAvailable, domain.StateInUse)
		expectE2EEvent(t, name, e2, d.ID, domain.StateInUse, domain.StateInactive)
		if id1, id2 := mustInt(t, e1.ID), mustInt(t, e2.ID); id1 >= id2 {
			t.Errorf("%s: event ids not increasing: %s then %s", name, e1.ID, e2.ID)
		}
	}
	expectE2EEvent(t, "filtered", inactiveOnB.next(t), d.ID, domain.StateInUse, domain.StateInactive)

	b.expect(http.MethodGet, "/v1/devices/"+uuid.NewString()+"/events", "", http.StatusNotFound)
}

func mustInt(t *testing.T, s string) int64 {
	t.Helper()
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatalf("event id %q: %v", s, err)
	}
	return n
}

func expectE2EEvent(t *testing.T, who string, f sseFrame, id uuid.UUID, from, to domain.State) {
	t.Helper()
	var data struct {
		DeviceID      uuid.UUID `json:"device_id"`
		PreviousState string    `json:"previous_state"`
		NewState      string    `json:"new_state"`
		ChangedAt     time.Time `json:"changed_at"`
	}
	if f.Event != "state_changed" || f.ID == "" || json.Unmarshal([]byte(f.Data), &data) != nil {
		t.Fatalf("%s: frame = %+v", who, f)
	}
	if data.DeviceID != id || data.PreviousState != from.String() || data.NewState != to.String() || data.ChangedAt.IsZero() {
		t.Fatalf("%s: event = %+v, want %s -> %s", who, data, from, to)
	}
}

// TestE2E_DeviceLifecycle exercises the REST rules against the real stack.
func TestE2E_DeviceLifecycle(t *testing.T) {
	pg.Reset(t)
	c := client{t, startReplica(t)}

	d := c.create("Pixel 9", "Google", "")
	if d.State != "available" || d.CreatedAt.IsZero() {
		t.Fatalf("created = %+v", d)
	}
	path := "/v1/devices/" + d.ID.String()

	// Creation time cannot be set or changed.
	c.expect(http.MethodPost, "/v1/devices", `{"name":"x","brand":"y","created_at":"2020-01-01T00:00:00Z"}`, http.StatusBadRequest)
	c.expect(http.MethodPatch, path, `{"created_at":"2020-01-01T00:00:00Z"}`, http.StatusBadRequest)
	c.expect(http.MethodPatch, path, `{"name":"Pixel 9 Pro"}`, http.StatusOK)

	// Name and brand are frozen while in use; deletion is refused.
	c.setState(d.ID, domain.StateInUse)
	c.expect(http.MethodPatch, path, `{"brand":"Other"}`, http.StatusConflict)
	c.expect(http.MethodPut, path, `{"name":"Other","brand":"Google","state":"in-use"}`, http.StatusConflict)
	c.expect(http.MethodDelete, path, "", http.StatusConflict)

	var got deviceJSON
	if err := json.Unmarshal(c.expect(http.MethodGet, path, "", http.StatusOK), &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "Pixel 9 Pro" || got.Brand != "Google" || got.State != "in-use" || !got.CreatedAt.Equal(d.CreatedAt) {
		t.Fatalf("device = %+v (created %v)", got, d.CreatedAt)
	}
	if !got.UpdatedAt.After(d.UpdatedAt) {
		t.Errorf("updated_at not advanced: %v -> %v", d.UpdatedAt, got.UpdatedAt)
	}

	// Release, then delete.
	c.setState(d.ID, domain.StateAvailable)
	c.expect(http.MethodDelete, path, "", http.StatusNoContent)
	c.expect(http.MethodGet, path, "", http.StatusNotFound)
	c.expect(http.MethodDelete, path, "", http.StatusNotFound)

	c.expect(http.MethodGet, "/readyz", "", http.StatusOK)
}

// TestE2E_ListPagination follows next links through filtered listings.
func TestE2E_ListPagination(t *testing.T) {
	pg.Reset(t)
	c := client{t, startReplica(t)}

	want := map[string][]uuid.UUID{} // brand -> ids, newest first
	for i := range 7 {
		brand := []string{"Google", "Apple"}[i%2]
		state := ""
		if i%3 == 0 {
			state = "in-use"
		}
		d := c.create(fmt.Sprintf("Device %d", i), brand, state)
		want[brand] = append([]uuid.UUID{d.ID}, want[brand]...)
		want["*"] = append([]uuid.UUID{d.ID}, want["*"]...)
	}

	collect := func(first string) []uuid.UUID {
		var ids []uuid.UUID
		next := first
		for pages := 0; next != ""; pages++ {
			if pages > 10 {
				t.Fatal("pagination does not terminate")
			}
			code, header, body := c.call(http.MethodGet, next, "")
			if code != http.StatusOK {
				t.Fatalf("GET %s: %d %s", next, code, body)
			}
			var page pageJSON
			if err := json.Unmarshal(body, &page); err != nil {
				t.Fatal(err)
			}
			for _, d := range page.Items {
				ids = append(ids, d.ID)
			}
			next = ""
			if link := header.Get("Link"); link != "" {
				next = strings.TrimSuffix(strings.TrimPrefix(link, "<"), `>; rel="next"`)
				if page.NextCursor == nil {
					t.Fatal("Link without next_cursor")
				}
			} else if page.NextCursor != nil {
				t.Fatal("next_cursor without Link")
			}
		}
		return ids
	}

	equalIDs := func(name string, got, want []uuid.UUID) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: got %d devices, want %d", name, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s: position %d = %v, want %v", name, i, got[i], want[i])
			}
		}
	}

	equalIDs("all", collect("/v1/devices?limit=2"), want["*"])
	equalIDs("brand", collect("/v1/devices?brand=gOoGlE&limit=1"), want["Google"])

	inUse := collect("/v1/devices?state=in-use&limit=2")
	if len(inUse) != 3 { // i = 0, 3, 6
		t.Fatalf("in-use devices = %d, want 3", len(inUse))
	}
	appleInUse := collect("/v1/devices?brand=Apple&state=in-use&limit=5")
	if len(appleInUse) != 1 { // i = 3
		t.Fatalf("Apple in-use devices = %d, want 1", len(appleInUse))
	}
}
