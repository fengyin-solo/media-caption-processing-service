package service

import (
	"testing"

	"captionsvc/internal/adapter"
)

func TestEachLeaseClosesBeforeNextItem(t *testing.T) {
	tracker := adapter.NewLeaseTracker(2)
	svc := NewBatchService(tracker)
	if err := svc.Process([]string{"cap-a", "cap-b", "cap-c", "cap-d"}, -1); err != nil {
		t.Fatalf("caption batch stopped before all items were processed: %v", err)
	}
	if active := tracker.Active(); active != 0 {
		t.Fatalf("caption leases still active after batch: %d", active)
	}
	if committed := tracker.Committed(); len(committed) != 4 {
		t.Fatalf("committed captions = %v, want all four", committed)
	}
}
