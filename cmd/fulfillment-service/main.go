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
// или возвращает fallback, если переменная окружения пуста или не содержит валидных хостов.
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

// getEnvOrDefault возвращает значение переменной окружения без лишних пробелов,
// либо fallback, если переменная не задана или пуста.
func getEnvOrDefault(key, fallback string) string {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	return val
}

func main() {
	// Читаем адреса брокеров Kafka из KAFKA_BROKERS (по умолчанию локальный брокер).
	brokers := parseBrokers(os.Getenv("KAFKA_BROKERS"), []string{"localhost:9092"})
	// Идентификатор consumer group: все консьюмеры сервиса используют его для трекинга оффсетов.
	groupID := getEnvOrDefault("KAFKA_CONSUMER_GROUP", "fulfillment-service")
	// Строка подключения к PostgreSQL (по умолчанию совпадает с локальным docker-compose).
	dbURL := getEnvOrDefault("DATABASE_URL", defaultDatabaseURL)

	// Создаём корневой контекст, который отменится автоматически при SIGINT (Ctrl+C) или SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Создаём пул подключений к PostgreSQL.
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("create pgx pool: %v", err)
	}
	// Гарантируем закрытие пула соединений при завершении main().
	defer pool.Close()

	// Проверяем доступность PostgreSQL на старте с таймаутом 5 секунд,
	// чтобы не стартовать вслепую при недоступной БД.
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 5*time.Second)
	err = pool.Ping(pingCtx)
	cancelPing()
	if err != nil {
		log.Fatalf("ping postgres: %v", err)
	}

	// Инициализируем репозитории:
	// - repo работает с товарными остатками;
	// - fulfillmentRepo меняет статусы заказов и пишет неизменяемый аудит-лог в order_events.
	repo := inventory.NewRepository()
	fulfillmentRepo := fulfillment.NewRepository(pool)

	// Создаём продюсер Kafka для публикации событий (например, items.reserved).
	producer := events.NewProducer(brokers)
	defer func() {
		if err := producer.Close(); err != nil {
			log.Printf("close kafka producer: %v", err)
		}
	}()

	// Собираем единый обработчик событий жизненного цикла заказов со всеми зависимостями.
	orderHandler := fulfillment.NewOrderEventHandler(pool, repo, producer, fulfillmentRepo)

	// Собираем список всех топиков Kafka, которые должен слушать fulfillment-service:
	// создание заказа и события жизненного цикла (резерв, отправка, отмена).
	topics := []string{
		getEnvOrDefault("KAFKA_ORDER_CREATED_TOPIC", "order.created"),
		getEnvOrDefault("KAFKA_ITEMS_RESERVED_TOPIC", "items.reserved"),
		getEnvOrDefault("KAFKA_SHIPMENT_DISPATCHED_TOPIC", "shipment.dispatched"),
		getEnvOrDefault("KAFKA_ORDER_CANCELLED_TOPIC", "order.cancelled"),
	}

	// wg отслеживает все запущенные горутины-консьюмеры, чтобы корректно дождаться их
	// остановки при graceful shutdown.
	var wg sync.WaitGroup

	// Для каждого топика поднимаем отдельного консьюмера в своей горутине.
	for _, t := range topics {
		topicName := t

		// Создаём консьюмера под конкретный топик и передаём ему orderHandler.Handle.
		c := fulfillment.NewConsumer(brokers, topicName, groupID, orderHandler.Handle)

		// Закрываем консьюмер при выходе из main(), чтобы освободить сокеты/ридер Kafka.
		defer func(name string, consumer *fulfillment.Consumer) {
			if err := consumer.Close(); err != nil {
				log.Printf("close kafka consumer (%s): %v", name, err)
			}
		}(topicName, c)

		log.Printf("fulfillment-service subscribed (brokers=%v, topic=%s, group=%s)", brokers, topicName, groupID)

		// Увеличиваем счётчик активных горутин перед стартом воркера.
		wg.Add(1)
		go func(name string, consumer *fulfillment.Consumer) {
			// Уменьшаем счётчик wg при выходе из горутины — даже если Run завершится с ошибкой.
			defer wg.Done()

			// Запускаем цикл чтения; context.Canceled при штатной остановке ошибкой не считаем.
			if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Printf("consumer (%s) stopped with error: %v", name, err)
				// Инициируем остановку всего сервиса при критической ошибке консьюмера.
				stop()
			}
		}(topicName, c)
	}

	// Единый стартовый лог со списком всех подключённых топиков.
	log.Printf("fulfillment-service started (brokers=%v, topics=%v, group=%s)", brokers, topics, groupID)

	// Блокируемся до получения сигнала остановки (SIGINT/SIGTERM) или вызова stop().
	<-ctx.Done()
	log.Println("shutdown signal received, stopping fulfillment-service...")

	// Даём воркерам до 5 секунд на завершение текущих операций после отмены ctx.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Ждём завершения всех горутин-консьюмеров в фоне, чтобы можно было применить таймаут.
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
