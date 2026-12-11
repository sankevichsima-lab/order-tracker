package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sankevichsima-lab/order-tracker/internal/events"
	"github.com/sankevichsima-lab/order-tracker/internal/fulfillment"
)

// OrderItem описывает одну товарную позицию внутри заказа.
type OrderItem struct {
	SKU      string `json:"sku"` // SKU — артикул или уникальный код товара (например, "BOOK-101").
	Quantity int    `json:"quantity"`
}

// OrderCreatedPayload описывает полезную нагрузку (данные) события создания заказа.
type OrderCreatedPayload struct {
	DealID string      `json:"deal_id,omitempty"` // DealID — идентификатор связанной сделки
	Items  []OrderItem `json:"items"`
}

// handleOrderEvent — базовая бизнес-логика обработки события заказа.
// На следующих шагах сюда можно подключить вызовы inventory/БД и ветвление по env.EventType.
func handleOrderEvent(ctx context.Context, env events.Envelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if env.EventType != events.TopicOrderCreated {
		log.Printf("skipping event with unexpected type: event_id=%s type=%s order_id=%s",
			env.EventID,
			env.EventType,
			env.OrderID)
		return nil
	}

	var payload OrderCreatedPayload
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal order.created payload (event_id=%s, order_id=%s): %w",
			env.EventID,
			env.OrderID,
			err)
	}

	if len(payload.Items) == 0 {
		return fmt.Errorf("order.created payload has no items (event_id=%s, order_id=%s)",
			env.EventID,
			env.OrderID)
	}

	for i, item := range payload.Items {
		if strings.TrimSpace(item.SKU) == "" || item.Quantity <= 0 {
			return fmt.Errorf("invalid item at index %d (sku=%q, qty=%d) for order_id=%s",
				i,
				item.SKU,
				item.Quantity,
				env.OrderID)
		}
	}

	log.Printf("parsed order.created: event_id=%s order_id=%s deal_id=%s items_count=%d occurred_at=%s",
		env.EventID,
		env.OrderID,
		payload.DealID,
		len(payload.Items),
		env.OccurredAt.Format(time.RFC3339))

	return nil
}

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

	// Создаём корневой контекст, который автоматически отменится при получении SIGINT(Ctrl + C)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Создаём обработчик событий, который будет вызываться консьюмером для каждого сообщения.
	handler := handleOrderEvent

	// Инициализируем Kafka-консьюмер с переданным обработчиком и параметрами подключения.
	consumer := fulfillment.NewConsumer(brokers, topic, groupID, handler)

	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("close kafka consumer: %v", err)
		}
	}()

	log.Printf("fulfillment-service started (brokers=%v, topic=%s, group=%s)", brokers, topic, groupID)

	// Запускаем цикл чтения сообщений в отдельной горутине, чтобы main не блокировался
	// и мог дождаться сигнала остановки и корректно завершить работу.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()

		// consumer.Run блокируется и читает сообщения до отмены ctx или критической ошибки
		if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("consumer stopped with error: %v", err)
			stop()
		}
	}()

	// Ждём, пока придёт сигнал завершения (SIGINT / SIGTERM) или вызовется stop().
	<-ctx.Done()
	log.Println("shutdown signal received, stopping fulfillment-service...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Ждём завершения горутины консьюмера либо истечения таймаута остановки.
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
