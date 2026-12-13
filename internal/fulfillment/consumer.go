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

type Handler func(ctx context.Context, env events.Envelope) error

type Consumer struct {
	reader         *kafka.Reader // клиент kafka-go для подключения к брокеру и чтения сообщений
	handler        Handler       // внешняя функция бизнес-логики для обработки события
	maxRetries     int           // максимальное число попыток обработать одно событие при ошибке
	retryDelays    time.Duration // базовая пауза между повторными попытками
	attemptTimeout time.Duration // максимальное время на одну попытку выполнения handler
	workerCount    int
}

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

// Run запускает бесконечный цикл чтения и обработки событий до отмены ctx.
// Возвращает nil при штатной остановке (отмена контекста или закрытие ридера).
func (c *Consumer) Run(ctx context.Context) error {
	workers := c.workerCount
	if workers <= 0 {
		workers = defaultWorkerCount
	}

	// Буферизованный канал задач позволяет читающему циклу не простаивать, пока воркеры заняты,
	// но при этом ограничивает количество задач в обработке в памяти.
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

		// Пытаемся распарсить сырые байты сообщения в структуру events.Envelope.
		var env events.Envelope
		if err := json.Unmarshal(msg.Value, &env); err != nil {
			log.Printf("unmarshal event (topic=%s partition=%d offset=%d): %v",
				msg.Topic, msg.Partition, msg.Offset, err)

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

// runWorker забирает задачи из канала jobs, выполняет их с ретраями и коммитит оффсет.
func (c *Consumer) runWorker(ctx context.Context, workerID int, jobs <-chan consumeJob) {
	for {
		select {
		case <-ctx.Done():
			return
		// Получаем очередную задачу job и флаг ok (false означает, что канал jobs закрыт)
		case job, ok := <-jobs:
			// Канал закрыт в Run: новых задач больше не будет, выходим из воркера
			if !ok {
				return
			}

			// Запускаем обработку события с повторными попытками, backoff и таймаутом на попытку.
			if err := c.processWithRetry(ctx, job.env); err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}

				// Все попытки ретраев исчерпаны, но событие завершилось обычной ошибкой — пишем лог с деталями.
				log.Printf("worker=%d: failed to process event_id=%s type=%s order_id=%s after %d attempts: %v",
					workerID, job.env.EventID, job.env.EventType, job.env.OrderID, c.maxRetries, err)

				// Коммитим оффсет через context.WithoutCancel, чтобы «проблемное» сообщение не блокировало
				// чтение следующих событий после перезапуска воркера.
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

// processWithRetry вызывает c.handler до maxRetries раз с нарастающей паузой между попытками.
// Прерывается сразу, если отменяется переданный контекст ctx.
func (c *Consumer) processWithRetry(ctx context.Context, env events.Envelope) error {
	var lastErr error

	for attempt := 1; attempt <= c.maxRetries; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Ограничиваем длительность одной попытки, чтобы зависший вызов не затянул работу.
		attemptCtx, cancel := context.WithTimeout(ctx, c.attemptTimeout)
		err := c.handler(attemptCtx, env)
		cancel()

		if err != nil {
			// Если отменился сам родительский ctx (остановка сервиса), сразу выходим.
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

func (c *Consumer) Close() error {
	if c.reader == nil {
		return nil
	}
	return c.reader.Close()
}
