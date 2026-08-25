package adapter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"captionsvc/internal/model"
)

type RetryPublisher struct {
	mu       sync.Mutex
	Failures int
	Calls    int
	Delay    time.Duration
}

func (p *RetryPublisher) Publish(ctx context.Context, _ []model.Segment) error {
	p.mu.Lock()
	p.Calls++
	shouldFail := p.Calls <= p.Failures
	p.mu.Unlock()
	if !shouldFail {
		return nil
	}
	timer := time.NewTimer(p.Delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return errors.New("temporary caption gateway failure")
	}
}

func (p *RetryPublisher) CallCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.Calls
}

type AuditEntry struct {
	Tenant  string
	TrackID string
	Text    string
}

type AuditSink struct {
	Gate    <-chan struct{}
	Entries chan AuditEntry
}

func (s *AuditSink) Record(envelope *model.Envelope) {
	if s.Gate != nil {
		<-s.Gate
	}
	text := ""
	if len(envelope.Segments) > 0 {
		text = envelope.Segments[0].Text
	}
	s.Entries <- AuditEntry{Tenant: envelope.Tenant, TrackID: envelope.TrackID, Text: text}
}

type EnvelopePool struct{ pool sync.Pool }

func NewEnvelopePool() *EnvelopePool {
	p := &EnvelopePool{}
	p.pool.New = func() any { return &model.Envelope{} }
	return p
}

func (p *EnvelopePool) Acquire() *model.Envelope { return p.pool.Get().(*model.Envelope) }

func (p *EnvelopePool) Release(envelope *model.Envelope) {
	envelope.Tenant = ""
	envelope.TrackID = ""
	envelope.Segments = nil
	p.pool.Put(envelope)
}

type Decoder struct {
	mu      sync.Mutex
	scratch []model.Segment
}

func (d *Decoder) Decode(texts ...string) []model.Segment {
	d.mu.Lock()
	defer d.mu.Unlock()
	if cap(d.scratch) < len(texts) {
		d.scratch = make([]model.Segment, len(texts))
	}
	d.scratch = d.scratch[:len(texts)]
	for i, text := range texts {
		d.scratch[i] = model.Segment{StartMS: i * 1000, Text: text}
	}
	return model.CloneSegments(d.scratch)
}

type TrackBuilder struct {
	mu sync.Mutex
}

func (b *TrackBuilder) Build(id, language string, parts []string) (track *model.Track, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	defer func() {
		if recovered := recover(); recovered != nil {
			track = nil
			err = fmt.Errorf("build caption track: %v", recovered)
		}
	}()
	local := &model.Track{ID: id, Language: language}
	for _, part := range parts {
		if part == "PANIC" {
			panic("invalid caption frame")
		}
		local.Segments = append(local.Segments, model.Segment{Text: part})
	}
	return local, nil
}

type DownstreamError struct {
	Rejected bool
	Message  string
}

func (e *DownstreamError) Error() string { return e.Message }

type DeliveryClient struct {
	mu        sync.Mutex
	Responses []error
	Calls     int
}

func (c *DeliveryClient) Send(_ context.Context, _ []model.Segment) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Calls++
	if len(c.Responses) == 0 {
		return nil
	}
	err := c.Responses[0]
	c.Responses = c.Responses[1:]
	if downstream, ok := err.(*DownstreamError); ok && downstream.Rejected {
		return &model.RejectedError{Reason: downstream.Message}
	}
	return err
}

func (c *DeliveryClient) CallCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Calls
}

type LeaseTracker struct {
	mu        sync.Mutex
	active    int
	limit     int
	committed []string
}

func NewLeaseTracker(limit int) *LeaseTracker { return &LeaseTracker{limit: limit} }

func (t *LeaseTracker) Acquire(id string) (*Lease, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.active >= t.limit {
		return nil, errors.New("caption resource limit reached")
	}
	t.active++
	return &Lease{id: id, tracker: t}, nil
}

func (t *LeaseTracker) Active() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.active
}

func (t *LeaseTracker) Committed() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.committed...)
}

type Lease struct {
	id      string
	tracker *LeaseTracker
	once    sync.Once
}

func (l *Lease) Close() error {
	l.once.Do(func() {
		l.tracker.mu.Lock()
		l.tracker.active--
		l.tracker.mu.Unlock()
	})
	return nil
}

func (l *Lease) Commit() error {
	// Committing releases the resource lease the same way Close does; the
	// shared once guarantees the decrement happens exactly once regardless of
	// which path runs, so committed captions do not leak their slots.
	l.once.Do(func() {
		l.tracker.mu.Lock()
		l.tracker.active--
		l.tracker.mu.Unlock()
	})
	l.tracker.mu.Lock()
	defer l.tracker.mu.Unlock()
	l.tracker.committed = append(l.tracker.committed, l.id)
	return nil
}
