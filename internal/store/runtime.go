package store

import (
	"errors"
	"sync"

	"captionsvc/internal/model"
)

type CaptionCache struct {
	mu     sync.RWMutex
	tracks map[string][]model.Segment
}

func NewCaptionCache() *CaptionCache {
	return &CaptionCache{tracks: make(map[string][]model.Segment)}
}

func (c *CaptionCache) Put(id string, segments []model.Segment) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tracks[id] = model.CloneSegments(segments)
}

func (c *CaptionCache) Get(id string) []model.Segment {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return model.CloneSegments(c.tracks[id])
}

type TrackCache struct {
	mu     sync.RWMutex
	tracks map[string]*model.Track
}

func NewTrackCache() *TrackCache { return &TrackCache{tracks: make(map[string]*model.Track)} }

func (c *TrackCache) Put(track *model.Track) {
	if track == nil {
		return
	}
	copyTrack := *track
	copyTrack.Segments = model.CloneSegments(track.Segments)
	c.mu.Lock()
	c.tracks[track.ID] = &copyTrack
	c.mu.Unlock()
}

func (c *TrackCache) Get(id string) (*model.Track, bool) {
	c.mu.RLock()
	track, ok := c.tracks[id]
	c.mu.RUnlock()
	if !ok {
		return nil, false
	}
	copyTrack := *track
	copyTrack.Segments = model.CloneSegments(track.Segments)
	return &copyTrack, true
}

type DeliveryTx struct {
	mu        sync.Mutex
	staged    []model.Segment
	committed []model.Segment
}

func (t *DeliveryTx) Stage(segments []model.Segment) {
	t.mu.Lock()
	t.staged = model.CloneSegments(segments)
	t.mu.Unlock()
}

func (t *DeliveryTx) Commit() {
	t.mu.Lock()
	t.committed = append(t.committed, t.staged...)
	t.staged = nil
	t.mu.Unlock()
}

func (t *DeliveryTx) Rollback() {
	t.mu.Lock()
	t.staged = nil
	t.mu.Unlock()
}

func (t *DeliveryTx) Committed() []model.Segment {
	t.mu.Lock()
	defer t.mu.Unlock()
	return model.CloneSegments(t.committed)
}

type JobStore struct {
	mu   sync.Mutex
	jobs map[string]model.DeliveryJob
}

func NewJobStore() *JobStore { return &JobStore{jobs: make(map[string]model.DeliveryJob)} }

func (s *JobStore) Apply(job model.DeliveryJob) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.jobs[job.ID]
	if ok && job.Version <= current.Version {
		// State only ever moves forward: a write carrying a version that is
		// not strictly newer than the stored version is rejected. This keeps
		// a late callback from an earlier attempt (an older version) from
		// regressing an already-terminal state back to "running".
		return false
	}
	s.jobs[job.ID] = job
	return true
}

func (s *JobStore) Get(id string) model.DeliveryJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.jobs[id]
}

type SnapshotStore struct {
	mu     sync.RWMutex
	tracks map[string]*model.Track
}

func NewSnapshotStore() *SnapshotStore { return &SnapshotStore{tracks: make(map[string]*model.Track)} }

func (s *SnapshotStore) Put(track *model.Track) {
	if track == nil {
		return
	}
	copyTrack := *track
	copyTrack.Segments = model.CloneSegments(track.Segments)
	s.mu.Lock()
	s.tracks[track.ID] = &copyTrack
	s.mu.Unlock()
}

func (s *SnapshotStore) UpdateLanguage(id, language string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	track, ok := s.tracks[id]
	if !ok {
		return errors.New("caption track not found")
	}
	track.Language = language
	return nil
}

func (s *SnapshotStore) List() []*model.Track {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*model.Track, 0, len(s.tracks))
	for _, track := range s.tracks {
		copyTrack := *track
		copyTrack.Segments = model.CloneSegments(track.Segments)
		result = append(result, &copyTrack)
	}
	return result
}
