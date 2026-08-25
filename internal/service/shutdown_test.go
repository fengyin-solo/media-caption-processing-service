package service

import (
	"context"
	"testing"
	"time"

	"captionsvc/internal/worker"
)

func TestRetryWorkerObservesRequestCancellation(t *testing.T) {
	retryWorker := &worker.RetryWorker{}
	svc := NewCancellationService(retryWorker)
	ctx, cancel := context.WithCancel(context.Background())
	svc.Start(ctx)
	deadline := time.Now().Add(40 * time.Millisecond)
	for svc.Calls() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	before := svc.Calls()
	time.Sleep(12 * time.Millisecond)
	if after := svc.Calls(); after != before {
		t.Fatalf("caption retries grew after cancellation: before=%d after=%d", before, after)
	}
	shutdownCtx, stop := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer stop()
	if err := svc.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("caption worker did not shut down after cancellation: %v", err)
	}
}
