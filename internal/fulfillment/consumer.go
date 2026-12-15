package fulfillment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/sankevichsima-lab/order-tracker/internal/events"
)

const defaultWorkerCount = 4

type consumeJob struct {
	msg kafka.Message
	env events.Envelope
}

// Handler processes a decoded order event envelope.
// Handler обрабатывает декодированный конверт события заказа.
type Handler func(ctx context.Context, env events.Envelope) error

// Consumer reads Kafka messages concurrently with bounded retries and per-attempt timeouts.
// Consumer читает сообщения из Kafka конкурентно с ограниченными ретраями и таймаутом на попытку.
type Consumer struct {
	reader         *kafka.Reader
	handler        Handler
	maxRetries     int
	retryDelays    time.Duration
	attemptTimeout time.Duration
	workerCount    int
}

// NewConsumer creates a Kafka consumer group reader with default retry and timeout settings.
// NewConsumer создает консьюмера группы Kafka с настройками ретраев и таймаутов по умолчанию.
func NewConsumer(brokers []string, topic string, groupID string, handler Handler) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        groupID,
		Topic:          topic,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
	})

	return &Consumer{
		reader:         reader,
		handler:        handler,
		maxRetries:     3,
		retryDelays:    500 * time.Millisecond,
		attemptTimeout: 3 * time.Second,
		workerCount:    defaultWorkerCount,
	}
}

// Run starts the fetch loop and worker pool until ctx is canceled or a terminal reader error occurs.
// Run запускает цикл чтения и пул воркеров до отмены ctx или фатальной ошибки ридера.
func (c *Consumer) Run(ctx context.Context) error {
	workers := c.workerCount
	if workers <= 0 {
		workers = defaultWorkerCount
	}

	// Bound in-flight buffered jobs so backpressure applies when workers are saturated.
	// Ограничиваем буфер задач, чтобы при загрузке воркеров срабатывало backpressure-ограничение.
	jobs := make(chan consumeJob, workers*2)
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			c.runWorker(ctx, workerID, jobs)
		}(i + 1)
	}

	defer func() {
		close(jobs)
		wg.Wait()
	}()

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}

			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) {
				return fmt.Errorf("fetch kafka message: %w", err)
			}

			log.Printf("fetch kafka message error: %v", err)

			timer := time.NewTimer(c.retryDelays)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			continue
		}

		var env events.Envelope
		if err := json.Unmarshal(msg.Value, &env); err != nil {
			log.Printf("unmarshal event (topic=%s partition=%d offset=%d): %v",
				msg.Topic, msg.Partition, msg.Offset, err)

			// Commit malformed payloads so poison messages do not block partition progress.
			// Коммитим невалидный payload, чтобы «битое» сообщение не заблокировало партицию.
			if commitErr := c.reader.CommitMessages(ctx, msg); commitErr != nil && !errors.Is(commitErr, context.Canceled) {
				log.Printf("commit malformed message offset=%d: %v", msg.Offset, commitErr)
			}
			continue
		}

		job := consumeJob{msg: msg, env: env}
		select {
		case <-ctx.Done():
			return nil
		case jobs <- job:
		}
	}
}

// runWorker consumes jobs from jobs, runs handler with retries, and commits offsets.
// runWorker забирает задачи из jobs, запускает handler с ретраями и коммитит оффсеты.
func (c *Consumer) runWorker(ctx context.Context, workerID int, jobs <-chan consumeJob) {
	for {
		select {
		case <-ctx.Done():
			return
		case job, ok := <-jobs:
			if !ok {
				return
			}

			if err := c.processWithRetry(ctx, job.env); err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}

				log.Printf("worker=%d: failed to process event_id=%s type=%s order_id=%s after %d attempts: %v",
					workerID, job.env.EventID, job.env.EventType, job.env.OrderID, c.maxRetries, err)

				// Commit even after exhausted retries so a single failing message does not stall the group.
				// Коммитим оффсет и после исчерпания ретраев, чтобы одно проблемное событие не стопорило группу.
				if commitErr := c.reader.CommitMessages(ctx, job.msg); commitErr != nil {
					log.Printf("worker=%d: commit failed message offset=%d: %v", workerID, job.msg.Offset, commitErr)
				}
				continue
			}
			if err := c.reader.CommitMessages(context.WithoutCancel(ctx), job.msg); err != nil {
				log.Printf("worker=%d: commit message offset=%d: %v", workerID, job.msg.Offset, err)
			}
		}
	}
}

// processWithRetry invokes c.handler up to maxRetries times with linear backoff and per-attempt timeout.
// processWithRetry вызывает c.handler до maxRetries раз с линейным backoff и таймаутом на попытку.
func (c *Consumer) processWithRetry(ctx context.Context, env events.Envelope) error {
	var lastErr error

	for attempt := 1; attempt <= c.maxRetries; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		attemptCtx, cancel := context.WithTimeout(ctx, c.attemptTimeout)
		err := c.handler(attemptCtx, env)
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			lastErr = err
			log.Printf("handler error (attempt %d/%d, event_id=%s): %v",
				attempt, c.maxRetries, env.EventID, err)

			if attempt == c.maxRetries {
				break
			}

			timer := time.NewTimer(c.retryDelays * time.Duration(attempt))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			continue
		}

		return nil
	}

	return lastErr
}

// Close closes the underlying Kafka reader.
// Close закрывает нижележащий Kafka reader.
func (c *Consumer) Close() error {
	if c.reader == nil {
		return nil
	}
	return c.reader.Close()
}
