package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"captionsvc/internal/adapter"
	"captionsvc/internal/model"
	"captionsvc/internal/store"
	"captionsvc/internal/worker"
)

type SessionService struct {
	publisher *adapter.RetryPublisher
}

func NewSessionService(publisher *adapter.RetryPublisher) *SessionService {
	return &SessionService{publisher: publisher}
}

func (s *SessionService) Process(ctx context.Context, segments []model.Segment, attempts int) error {
	var last error
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		last = s.publisher.Publish(ctx, segments)
		if last == nil || errors.Is(last, context.Canceled) || errors.Is(last, context.DeadlineExceeded) {
			return last
		}
	}
	return last
}

type EnvelopeService struct {
	pool  *adapter.EnvelopePool
	audit *adapter.AuditSink
}

func NewEnvelopeService(pool *adapter.EnvelopePool, audit *adapter.AuditSink) *EnvelopeService {
	return &EnvelopeService{pool: pool, audit: audit}
}

func (s *EnvelopeService) Dispatch(tenant, trackID string, segments []model.Segment) {
	envelope := s.pool.Acquire()
	envelope.Tenant = tenant
	envelope.TrackID = trackID
	envelope.Segments = model.CloneSegments(segments)
	snapshot := *envelope
	snapshot.Segments = model.CloneSegments(envelope.Segments)
	go s.audit.Record(&snapshot)
	s.pool.Release(envelope)
}

type DecodeService struct {
	decoder *adapter.Decoder
	cache   *store.CaptionCache
}

func NewDecodeService(decoder *adapter.Decoder, cache *store.CaptionCache) *DecodeService {
	return &DecodeService{decoder: decoder, cache: cache}
}

func (s *DecodeService) DecodeAndCache(id string, texts ...string) []model.Segment {
	segments := s.decoder.Decode(texts...)
	s.cache.Put(id, segments)
	return model.CloneSegments(segments)
}

type BuildService struct {
	builder *adapter.TrackBuilder
	cache   *store.TrackCache
}

func NewBuildService(builder *adapter.TrackBuilder, cache *store.TrackCache) *BuildService {
	return &BuildService{builder: builder, cache: cache}
}

func (s *BuildService) Build(id string, parts []string) (*model.Track, error) {
	track, err := s.builder.Build(id, "en", parts)
	if err != nil {
		return nil, err
	}
	s.cache.Put(track)
	return track, nil
}

func (s *BuildService) Cached(id string) (*model.Track, bool) { return s.cache.Get(id) }

type CollectionService struct{}

func (CollectionService) Collect(parts []string) ([]string, error) {
	out, errs := worker.Produce(parts)
	var collected []string
	for out != nil || errs != nil {
		select {
		case part, ok := <-out:
			if !ok {
				out = nil
				continue
			}
			collected = append(collected, part)
		case err, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			if err != nil {
				return collected, err
			}
		}
	}
	return collected, nil
}

type DeliveryService struct {
	client *adapter.DeliveryClient
	tx     *store.DeliveryTx
}

func NewDeliveryService(client *adapter.DeliveryClient, tx *store.DeliveryTx) *DeliveryService {
	return &DeliveryService{client: client, tx: tx}
}

func (s *DeliveryService) Deliver(ctx context.Context, segments []model.Segment, attempts int) error {
	s.tx.Stage(segments)
	for i := 0; i < attempts; i++ {
		err := s.client.Send(ctx, segments)
		if err == nil {
			s.tx.Commit()
			return nil
		}
		if model.IsRejected(err) {
			s.tx.Rollback()
			return err
		}
	}
	s.tx.Rollback()
	return errors.New("caption delivery attempts exhausted")
}

type CancellationService struct {
	worker *worker.RetryWorker
}

func NewCancellationService(retryWorker *worker.RetryWorker) *CancellationService {
	return &CancellationService{worker: retryWorker}
}

func (s *CancellationService) Start(ctx context.Context) { s.worker.Start(ctx, 2*time.Millisecond) }

func (s *CancellationService) Calls() int64 { return s.worker.Calls() }

func (s *CancellationService) Shutdown(ctx context.Context) error { return s.worker.Shutdown(ctx) }

type BatchService struct {
	tracker *adapter.LeaseTracker
}

func NewBatchService(tracker *adapter.LeaseTracker) *BatchService {
	return &BatchService{tracker: tracker}
}

func (s *BatchService) Process(ids []string, failAt int) error {
	for index, id := range ids {
		if err := s.processOne(id, index == failAt); err != nil {
			return err
		}
	}
	return nil
}

func (s *BatchService) processOne(id string, fail bool) (err error) {
	lease, err := s.tracker.Acquire(id)
	if err != nil {
		return err
	}
	defer lease.Close()
	if fail {
		return fmt.Errorf("caption %s rejected", id)
	}
	return lease.Commit()
}

type SideEffectSink struct {
	mu   sync.Mutex
	keys map[string]struct{}
}

func NewSideEffectSink() *SideEffectSink { return &SideEffectSink{keys: make(map[string]struct{})} }

func (s *SideEffectSink) Apply(key string) {
	s.mu.Lock()
	s.keys[key] = struct{}{}
	s.mu.Unlock()
}

func (s *SideEffectSink) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.keys)
}

type JobService struct {
	store *store.JobStore
	sink  *SideEffectSink
}

func NewJobService(jobStore *store.JobStore, sink *SideEffectSink) *JobService {
	return &JobService{store: jobStore, sink: sink}
}

func (s *JobService) Start(id string) model.DeliveryJob {
	job := model.DeliveryJob{ID: id, Version: 1, State: "running", IdempotencyKey: id}
	s.store.Apply(job)
	s.sink.Apply(job.IdempotencyKey)
	return job
}

func (s *JobService) Retry(previous model.DeliveryJob) model.DeliveryJob {
	retry := previous
	retry.Version++
	retry.State = "complete"
	// The idempotency key stays stable across retries of the same delivery: it
	// is derived only from the job ID, never the version. A version-qualified
	// key would let a retry pass the dedup sink as a fresh entry and emit a
	// second external result for what is one delivery.
	retry.IdempotencyKey = retry.ID
	s.store.Apply(retry)
	s.sink.Apply(retry.IdempotencyKey)
	return retry
}

func (s *JobService) DelayedCallback(previous model.DeliveryJob) bool {
	previous.State = "running"
	return s.store.Apply(previous)
}

func (s *JobService) Current(id string) model.DeliveryJob { return s.store.Get(id) }

type SnapshotService struct {
	store *store.SnapshotStore
}

func NewSnapshotService(snapshotStore *store.SnapshotStore) *SnapshotService {
	return &SnapshotService{store: snapshotStore}
}

func (s *SnapshotService) Capture() []*model.Track {
	tracks := s.store.List()
	result := make([]*model.Track, 0, len(tracks))
	for _, track := range tracks {
		copyTrack := *track
		copyTrack.Segments = model.CloneSegments(track.Segments)
		result = append(result, &copyTrack)
	}
	return result
}
