package model

import "errors"

type Segment struct {
	StartMS int
	Text    string
}

type Track struct {
	ID       string
	Language string
	Segments []Segment
}

type Envelope struct {
	Tenant   string
	TrackID  string
	Segments []Segment
}

type DeliveryJob struct {
	ID             string
	Version        int
	State          string
	IdempotencyKey string
}

type RejectedError struct {
	Reason string
}

func (e *RejectedError) Error() string { return "caption batch rejected: " + e.Reason }

func IsRejected(err error) bool {
	var rejected *RejectedError
	return errors.As(err, &rejected)
}

func CloneSegments(in []Segment) []Segment {
	return append([]Segment(nil), in...)
}
