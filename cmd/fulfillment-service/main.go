package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sankevichsima-lab/order-tracker/internal/events"
	"github.com/sankevichsima-lab/order-tracker/internal/fulfillment"
	"github.com/sankevichsima-lab/order-tracker/internal/inventory"
)

const defaultDatabaseURL = "postgres://order_user:order_password@localhost:5432/order_tracker?sslmode=disable"

// parseBrokers parses a comma-separated broker string into a slice or returns fallback when empty.
// parseBrokers разбивает строку брокеров через запятую в срез или возвращает fallback при пустом вводе.
func parseBrokers(raw string, fallback []string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}

	parts := strings.Split(trimmed, ",")
	result := make([]string, 0, len(parts))

	for _, p := range parts {
		if item := strings.TrimSpace(p); item != "" {
			result = append(result, item)
		}
	}

	if len(result) == 0 {
		return fallback
	}
	return result
}

// getEnvOrDefault returns the trimmed environment variable value or fallback when unset or blank.
// getEnvOrDefault возвращает значение переменной окружения без пробелов или fallback, если она пуста.
func getEnvOrDefault(key, fallback string) string {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	return val
}

func main() {
	brokers := parseBrokers(os.Getenv("KAFKA_BROKERS"), []string{"localhost:9092"})
	groupID := getEnvOrDefault("KAFKA_CONSUMER_GROUP", "fulfillment-service")
	dbURL := getEnvOrDefault("DATABASE_URL", defaultDatabaseURL)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("create pgx pool: %v", err)
	}
	defer pool.Close()

	// Fail fast on startup if PostgreSQL is unreachable so the service does not run half-initialized.
	// Проверяем доступность PostgreSQL на старте, чтобы сервис не запускался в нерабочем состоянии.
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 5*time.Second)
	err = pool.Ping(pingCtx)
	cancelPing()
	if err != nil {
		log.Fatalf("ping postgres: %v", err)
	}

	repo := inventory.NewRepository()
	fulfillmentRepo := fulfillment.NewRepository(pool)

	producer := events.NewProducer(brokers)
	defer func() {
		if err := producer.Close(); err != nil {
			log.Printf("close kafka producer: %v", err)
		}
	}()

	orderHandler := fulfillment.NewOrderEventHandler(pool, repo, producer, fulfillmentRepo)

	topics := []string{
		getEnvOrDefault("KAFKA_ORDER_CREATED_TOPIC", "order.created"),
		getEnvOrDefault("KAFKA_ITEMS_RESERVED_TOPIC", "items.reserved"),
		getEnvOrDefault("KAFKA_SHIPMENT_DISPATCHED_TOPIC", "shipment.dispatched"),
		getEnvOrDefault("KAFKA_ORDER_CANCELLED_TOPIC", "order.cancelled"),
	}

	var wg sync.WaitGroup

	// Run a dedicated consumer goroutine per topic and trigger service shutdown on fatal consumer errors.
	// Запускаем отдельный консьюмер на каждый топик и инициируем остановку при фатальной ошибке.
	for _, t := range topics {
		topicName := t

		c := fulfillment.NewConsumer(brokers, topicName, groupID, orderHandler.Handle)

		defer func(name string, consumer *fulfillment.Consumer) {
			if err := consumer.Close(); err != nil {
				log.Printf("close kafka consumer (%s): %v", name, err)
			}
		}(topicName, c)

		log.Printf("fulfillment-service subscribed (brokers=%v, topic=%s, group=%s)", brokers, topicName, groupID)

		wg.Add(1)
		go func(name string, consumer *fulfillment.Consumer) {
			defer wg.Done()

			if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Printf("consumer (%s) stopped with error: %v", name, err)
				stop()
			}
		}(topicName, c)
	}

	log.Printf("fulfillment-service started (brokers=%v, topics=%v, group=%s)", brokers, topics, groupID)

	<-ctx.Done()
	log.Println("shutdown signal received, stopping fulfillment-service...")

	// Wait asynchronously for consumers with a bounded timeout so shutdown cannot hang indefinitely.
	// Ждём завершения консьюмеров в фоне с таймаутом, чтобы graceful shutdown не завис бесконечно.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	doneCh := make(chan struct{})
	go func() {
		wg.Wait()
		close(doneCh)
	}()

	select {
	case <-doneCh:
		log.Println("fulfillment-service stopped cleanly")
	case <-shutdownCtx.Done():
		log.Println("shutdown timeout reached, forcing exit")
	}
}
