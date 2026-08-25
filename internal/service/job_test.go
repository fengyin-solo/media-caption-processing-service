package service

import (
	"testing"

	"captionsvc/internal/store"
)

func TestRetryKeepsTerminalStateAndSingleSideEffect(t *testing.T) {
	jobs := store.NewJobStore()
	sink := NewSideEffectSink()
	svc := NewJobService(jobs, sink)
	first := svc.Start("caption-42")
	retry := svc.Retry(first)
	if retry.State != "complete" {
		t.Fatalf("caption retry did not complete: %+v", retry)
	}
	if applied := svc.DelayedCallback(first); applied {
		t.Fatal("older caption callback overwrote the retry result")
	}
	current := svc.Current("caption-42")
	if current.State != "complete" || current.Version != 2 {
		t.Fatalf("caption job moved back from terminal state: %+v", current)
	}
	if count := sink.Count(); count != 1 {
		t.Fatalf("caption delivery side effect ran %d times, want 1", count)
	}
}
