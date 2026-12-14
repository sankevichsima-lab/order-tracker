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

// parseBrokers разбивает строку вида "host1:9092,host2:9092" на срез адресов
// или возвращает fallback, если переменная пуста.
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

// getEnvOrDefault возвращает значение переменной окружения либо значение по умолчанию.
func getEnvOrDefault(key, fallback string) string {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	return val
}

func main() {
	// Читаем адреса брокеров Kafka из переменной окружения KAFKA_BROKERS,
	// а если её нет — используем локальный брокер по умолчанию.
	brokers := parseBrokers(os.Getenv("KAFKA_BROKERS"), []string{"localhost:9092"})
	// Читаем имя топика (по умолчанию order.created).
	topic := getEnvOrDefault("KAFKA_ORDER_CREATED_TOPIC", "order.created")
	// Идентификатор группы консьюмеров, чтобы Kafka отслеживала смещения для fulfillment-service.
	groupID := getEnvOrDefault("KAFKA_CONSUMER_GROUP", "fulfillment-service")
	// Строка подключения к PostgreSQL (подходит под параметры из docker-compose.yml).
	dbURL := getEnvOrDefault("DATABASE_URL", defaultDatabaseURL)

	// Создаём корневой контекст, который автоматически отменится при получении SIGINT (Ctrl+C) или SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("create pgx pool: %v", err)
	}
	defer pool.Close()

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

	consumer := fulfillment.NewConsumer(brokers, topic, groupID, orderHandler.Handle)

	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("close kafka consumer: %v", err)
		}
	}()

	log.Printf("fulfillment-service started (brokers=%v, topic=%s, group=%s)", brokers, topic, groupID)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("consumer stopped with error: %v", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Println("shutdown signal received, stopping fulfillment-service...")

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
