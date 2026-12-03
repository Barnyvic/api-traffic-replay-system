package capture

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

type Stats struct {
	Submitted  uint64 `json:"submitted"`
	Stored     uint64 `json:"stored"`
	Dropped    uint64 `json:"dropped"`
	Failed     uint64 `json:"failed"`
	QueueDepth int    `json:"queueDepth"`
	QueueSize  int    `json:"queueSize"`
}

type Options struct {
	Store       Store
	Policy      *sanitization.Policy
	Logger      *slog.Logger
	QueueSize   int
	Workers     int
	SaveTimeout time.Duration

	Now   func() time.Time
	NewID func() string
}

type Pipeline struct {
	opts  Options
	queue chan Exchange
	wg    sync.WaitGroup

	mu     sync.RWMutex
	closed bool

	submitted atomic.Uint64
	stored    atomic.Uint64
	dropped   atomic.Uint64
	failed    atomic.Uint64
}

func NewPipeline(o Options) (*Pipeline, error) {
	if o.Store == nil {
		return nil, errors.New("capture pipeline needs a store")
	}
	if o.Policy == nil {
		return nil, errors.New("capture pipeline needs a sanitization policy")
	}
	if o.QueueSize < 1 {
		return nil, fmt.Errorf("queue size must be at least 1, got %d", o.QueueSize)
	}
	if o.Workers < 1 {
		return nil, fmt.Errorf("workers must be at least 1, got %d", o.Workers)
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.SaveTimeout <= 0 {
		o.SaveTimeout = 5 * time.Second
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.NewID == nil {
		o.NewID = NewID
	}

	p := &Pipeline{opts: o, queue: make(chan Exchange, o.QueueSize)}
	for i := 0; i < o.Workers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
	return p, nil
}

func (p *Pipeline) Submit(ex Exchange) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		p.dropped.Add(1)
		return false
	}
	select {
	case p.queue <- ex:
		p.submitted.Add(1)
		return true
	default:
		p.dropped.Add(1)
		return false
	}
}

func (p *Pipeline) Stats() Stats {
	return Stats{
		Submitted:  p.submitted.Load(),
		Stored:     p.stored.Load(),
		Dropped:    p.dropped.Load(),
		Failed:     p.failed.Load(),
		QueueDepth: len(p.queue),
		QueueSize:  cap(p.queue),
	}
}

func (p *Pipeline) Close(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("capture pipeline did not drain: %w", ctx.Err())
	}
}

func (p *Pipeline) worker() {
	defer p.wg.Done()
	for ex := range p.queue {
		p.process(ex)
	}
}

func (p *Pipeline) process(ex Exchange) {
	defer func() {
		if r := recover(); r != nil {
			p.failed.Add(1)
			p.opts.Logger.Error("capture worker recovered from panic", "panic", fmt.Sprint(r))
		}
	}()

	id := ex.CaptureID
	if id == "" {
		id = p.opts.NewID()
	}
	c := Build(ex, p.opts.Policy, id, p.opts.Now())

	ctx, cancel := context.WithTimeout(context.Background(), p.opts.SaveTimeout)
	defer cancel()
	if err := p.opts.Store.Save(ctx, c); err != nil {
		p.failed.Add(1)
		p.opts.Logger.Error("capture not stored", "captureId", c.ID, "error", err)
		return
	}
	p.stored.Add(1)
}
