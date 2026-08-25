package worker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

func Produce(parts []string) (<-chan string, <-chan error) {
	out := make(chan string)
	errCh := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errCh)
		for _, part := range parts {
			if part == "INVALID" {
				errCh <- errors.New("invalid caption segment")
				return
			}
			out <- part
		}
	}()
	return out, errCh
}

type RetryWorker struct {
	calls atomic.Int64
	wg    sync.WaitGroup
}

func (w *RetryWorker) Start(ctx context.Context, delay time.Duration) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ticker := time.NewTicker(delay)
		defer ticker.Stop()
		ctx = context.Background()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				w.calls.Add(1)
			}
		}
	}()
}

func (w *RetryWorker) Calls() int64 { return w.calls.Load() }

func (w *RetryWorker) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
