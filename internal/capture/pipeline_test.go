package capture

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

type fakeStore struct {
	mu    sync.Mutex
	saved []Capture
	gate  chan struct{}
	err   error
	panic bool
}

func (f *fakeStore) Save(ctx context.Context, c Capture) error {
	if f.gate != nil {
		select {
		case <-f.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if f.panic {
		panic("boom")
	}
	if f.err != nil {
		return f.err
	}
	f.mu.Lock()
	f.saved = append(f.saved, c)
	f.mu.Unlock()
	return nil
}

func (f *fakeStore) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.saved)
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newPipeline(t *testing.T, store Store, queue, workers int) *Pipeline {
	t.Helper()
	p, err := NewPipeline(Options{Store: store, Policy: sanitization.Default(), Logger: quiet(), QueueSize: queue, Workers: workers})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func exchange(url string) Exchange {
	return Exchange{Method: "GET", URL: url, ResponseStatus: 200, RequestHeaders: http.Header{}, ResponseHeaders: http.Header{}}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func closeAndWait(t *testing.T, p *Pipeline) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestOptionsAreValidated(t *testing.T) {
	good := Options{Store: &fakeStore{}, Policy: sanitization.Default(), QueueSize: 1, Workers: 1}
	cases := map[string]func(*Options){
		"no store":     func(o *Options) { o.Store = nil },
		"no policy":    func(o *Options) { o.Policy = nil },
		"zero queue":   func(o *Options) { o.QueueSize = 0 },
		"zero workers": func(o *Options) { o.Workers = 0 },
	}
	for name, mutate := range cases {
		o := good
		mutate(&o)
		if _, err := NewPipeline(o); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestSubmittedExchangesAreSanitisedAndStored(t *testing.T) {
	store := &fakeStore{}
	p := newPipeline(t, store, 8, 2)

	ex := exchange("/cb?access_token=SECRET")
	ex.RequestHeaders.Set("Authorization", "Bearer SECRET")
	if !p.Submit(ex) {
		t.Fatal("Submit should accept work while there is room")
	}
	closeAndWait(t, p)

	if store.count() != 1 {
		t.Fatalf("stored %d, want 1", store.count())
	}
	got := store.saved[0]
	if got.ID == "" || got.RequestHeaders["Authorization"][0] != sanitization.Redacted || got.RedactionVersion == "" {
		t.Fatalf("what reached the store was not sanitised: %+v", got)
	}
	if s := p.Stats(); s.Submitted != 1 || s.Stored != 1 || s.Dropped != 0 || s.Failed != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestSubmitNeverBlocksAndDropsWhenSaturated(t *testing.T) {
	store := &fakeStore{gate: make(chan struct{})}
	p := newPipeline(t, store, 2, 1)

	accepted, dropped := 0, 0
	start := time.Now()
	for i := 0; i < 50; i++ {
		if p.Submit(exchange("/x")) {
			accepted++
		} else {
			dropped++
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Submit blocked the caller for %v while storage was stalled", elapsed)
	}
	if dropped == 0 || accepted == 0 || accepted > 3 {
		t.Fatalf("accepted=%d dropped=%d (queue of 2 + 1 in flight can hold at most 3)", accepted, dropped)
	}
	if s := p.Stats(); s.Dropped != uint64(dropped) || s.QueueSize != 2 {
		t.Fatalf("stats = %+v", s)
	}

	close(store.gate)
	closeAndWait(t, p)
	if store.count() != accepted {
		t.Fatalf("stored %d, want %d (everything accepted must be stored)", store.count(), accepted)
	}
}

func TestCloseDrainsQueuedWork(t *testing.T) {
	store := &fakeStore{}
	p := newPipeline(t, store, 100, 1)
	for i := 0; i < 100; i++ {
		if !p.Submit(exchange("/x")) {
			t.Fatal("unexpected drop")
		}
	}
	closeAndWait(t, p)
	if store.count() != 100 {
		t.Fatalf("stored %d of 100 after Close", store.count())
	}
}

func TestSubmitAfterCloseIsDroppedNotPanicking(t *testing.T) {
	p := newPipeline(t, &fakeStore{}, 2, 1)
	closeAndWait(t, p)

	if p.Submit(exchange("/late")) {
		t.Fatal("a closed pipeline must not accept work")
	}
	if p.Stats().Dropped != 1 {
		t.Fatalf("stats = %+v", p.Stats())
	}
	closeAndWait(t, p)
}

func TestCloseGivesUpAtTheDeadlineWhenStorageIsStuck(t *testing.T) {
	store := &fakeStore{gate: make(chan struct{})}
	p, err := NewPipeline(Options{Store: store, Policy: sanitization.Default(), Logger: quiet(), QueueSize: 2, Workers: 1, SaveTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	p.Submit(exchange("/x"))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := p.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close = %v, want a deadline error", err)
	}
	close(store.gate)
}

func TestStoreFailuresAreCountedAndDoNotStopTheWorkers(t *testing.T) {
	store := &fakeStore{err: errors.New("db down")}
	p := newPipeline(t, store, 8, 1)
	for i := 0; i < 3; i++ {
		p.Submit(exchange("/x"))
	}
	waitFor(t, "failures", func() bool { return p.Stats().Failed == 3 })

	store.mu.Lock()
	store.err = nil
	store.mu.Unlock()
	p.Submit(exchange("/recovered"))
	closeAndWait(t, p)

	if s := p.Stats(); s.Failed != 3 || s.Stored != 1 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestAStorePanicDoesNotKillTheWorker(t *testing.T) {
	store := &fakeStore{panic: true}
	p := newPipeline(t, store, 8, 1)
	p.Submit(exchange("/boom"))
	waitFor(t, "recovered panic", func() bool { return p.Stats().Failed == 1 })

	store.mu.Lock()
	store.panic = false
	store.mu.Unlock()
	p.Submit(exchange("/after"))
	closeAndWait(t, p)

	if s := p.Stats(); s.Stored != 1 || s.Failed != 1 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestSaveTimeoutIsEnforced(t *testing.T) {
	store := &fakeStore{gate: make(chan struct{})}
	p, err := NewPipeline(Options{Store: store, Policy: sanitization.Default(), Logger: quiet(), QueueSize: 2, Workers: 1, SaveTimeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	p.Submit(exchange("/slow"))
	waitFor(t, "timeout counted as failure", func() bool { return p.Stats().Failed == 1 })
	closeAndWait(t, p)
}

func TestConcurrentSubmittersAreSafe(t *testing.T) {
	store := &fakeStore{}
	p := newPipeline(t, store, 64, 4)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				p.Submit(exchange("/x"))
			}
		}()
	}
	wg.Wait()
	closeAndWait(t, p)

	s := p.Stats()
	if s.Submitted+s.Dropped != 1600 {
		t.Fatalf("every Submit must be either accepted or dropped: %+v", s)
	}
	if s.Stored != s.Submitted || uint64(store.count()) != s.Stored {
		t.Fatalf("accepted work must all be stored: %+v stored=%d", s, store.count())
	}
}

func TestPreassignedCaptureIDIsKept(t *testing.T) {
	store := &fakeStore{}
	p := newPipeline(t, store, 4, 1)
	ex := exchange("/x")
	ex.CaptureID = "11111111-2222-4333-8444-555555555555"
	p.Submit(ex)
	p.Submit(exchange("/y"))
	closeAndWait(t, p)

	ids := map[string]bool{}
	for _, c := range store.saved {
		ids[c.ID] = true
	}
	if !ids["11111111-2222-4333-8444-555555555555"] || len(ids) != 2 {
		t.Fatalf("ids = %v", ids)
	}
}
