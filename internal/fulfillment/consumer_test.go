package fulfillment

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sankevichsima-lab/order-tracker/internal/events"
)

// TestNewConsumerAndCloseNilReader проверяет инициализацию Consumer через NewConsumer
// и безопасный вызов Close() при reader == nil.
func TestNewConsumerAndCloseNilReader(t *testing.T) {
	called := false
	c := NewConsumer([]string{"localhost:9092"}, events.TopicOrderCreated, "fulfillment-group", func(ctx context.Context, env events.Envelope) error {
		called = true
		return nil
	})

	if c == nil {
		t.Fatal("expected non-nil Consumer")
	}
	if c.reader == nil {
		t.Fatal("expected initialized kafka reader")
	}
	if c.handler == nil {
		t.Fatal("expected handler to be set")
	}
	if c.maxRetries <= 0 || c.workerCount <= 0 {
		t.Fatalf("expected positive defaults, got maxRetries=%d workerCount=%d", c.maxRetries, c.workerCount)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("unexpected error closing reader: %v", err)
	}
	if called {
		t.Fatal("handler should not have been called")
	}

	nilReaderConsumer := &Consumer{}
	if err := nilReaderConsumer.Close(); err != nil {
		t.Fatalf("expected nil error when reader is nil, got %v", err)
	}
}

// TestConsumer_ProcessWithRetry проверяет успешное выполнение, ретраи после ошибки,
// возврат последней ошибки при исчерпании попыток и выход при отмене контекста.
func TestConsumer_ProcessWithRetry(t *testing.T) {
	env := events.Envelope{
		EventID:    "evt-1",
		EventType:  events.TopicOrderCreated,
		OrderID:    "ord-1",
		OccurredAt: time.Now().UTC(),
	}

	t.Run("succeeds on first attempt with deadline set", func(t *testing.T) {
		var attempts atomic.Int32
		c := &Consumer{
			maxRetries:     3,
			retryDelays:    5 * time.Millisecond,
			attemptTimeout: 200 * time.Millisecond,
			handler: func(ctx context.Context, gotEnv events.Envelope) error {
				attempts.Add(1)
				if gotEnv.EventID != env.EventID {
					t.Errorf("got EventID %q, want %q", gotEnv.EventID, env.EventID)
				}
				if _, ok := ctx.Deadline(); !ok {
					t.Error("expected attempt context to have a deadline")
				}
				return nil
			},
		}

		if err := c.processWithRetry(context.Background(), env); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected 1 attempt, got %d", attempts.Load())
		}
	})

	t.Run("retries on error and succeeds on second attempt", func(t *testing.T) {
		var attempts atomic.Int32
		errBoom := errors.New("temporary failure")
		c := &Consumer{
			maxRetries:     3,
			retryDelays:    5 * time.Millisecond,
			attemptTimeout: 200 * time.Millisecond,
			handler: func(ctx context.Context, gotEnv events.Envelope) error {
				n := attempts.Add(1)
				if n == 1 {
					return errBoom
				}
				return nil
			},
		}

		if err := c.processWithRetry(context.Background(), env); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if attempts.Load() != 2 {
			t.Fatalf("expected 2 attempts, got %d", attempts.Load())
		}
	})

	t.Run("returns last error after exhausting retries", func(t *testing.T) {
		var attempts atomic.Int32
		errPersistent := errors.New("persistent failure")
		c := &Consumer{
			maxRetries:     3,
			retryDelays:    5 * time.Millisecond,
			attemptTimeout: 200 * time.Millisecond,
			handler: func(ctx context.Context, gotEnv events.Envelope) error {
				attempts.Add(1)
				return errPersistent
			},
		}

		err := c.processWithRetry(context.Background(), env)
		if !errors.Is(err, errPersistent) {
			t.Fatalf("expected error %v, got %v", errPersistent, err)
		}
		if attempts.Load() != 3 {
			t.Fatalf("expected 3 attempts, got %d", attempts.Load())
		}
	})

	t.Run("aborts backoff sleep when context is canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		errRetry := errors.New("retry me")
		c := &Consumer{
			maxRetries:     3,
			retryDelays:    5 * time.Second,
			attemptTimeout: 200 * time.Millisecond,
			handler: func(attemptCtx context.Context, gotEnv events.Envelope) error {
				cancel()
				return errRetry
			},
		}

		start := time.Now()
		err := c.processWithRetry(ctx, env)
		elapsed := time.Since(start)

		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if elapsed > time.Second {
			t.Fatalf("expected fast exit on context cancel, took %v", elapsed)
		}
	})
}

// TestConsumer_RunWorkerExitsOnClosedChannel проверяет завершение воркера при закрытии jobs.
func TestConsumer_RunWorkerExitsOnClosedChannel(t *testing.T) {
	c := &Consumer{
		maxRetries:     1,
		retryDelays:    5 * time.Millisecond,
		attemptTimeout: 100 * time.Millisecond,
		handler: func(ctx context.Context, env events.Envelope) error {
			return nil
		},
	}

	jobs := make(chan consumeJob)
	done := make(chan struct{})

	go func() {
		defer close(done)
		c.runWorker(context.Background(), 1, jobs)
	}()

	close(jobs)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for runWorker to exit on closed channel")
	}
}
