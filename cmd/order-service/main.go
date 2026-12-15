package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sankevichsima-lab/order-tracker/internal/events"
	"github.com/sankevichsima-lab/order-tracker/internal/order"
)

// parseBrokers splits a comma-separated broker list and falls back to localhost:9092 when empty.
// parseBrokers разбивает список брокеров через запятую и возвращает localhost:9092 при пустом значении.
func parseBrokers(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return []string{"localhost:9092"}
	}

	parts := strings.Split(raw, ",")
	brokers := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}

	if len(brokers) == 0 {
		return []string{"localhost:9092"}
	}
	return brokers
}

func main() {
	cfg, err := order.LoadConfig()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	brokers := parseBrokers(os.Getenv("KAFKA_BROKERS"))

	producer := events.NewProducer(brokers)
	defer func() {
		if err := producer.Close(); err != nil {
			log.Printf("close kafka producer: %v", err)
		}
	}()

	eventSvc := order.NewOrderEventService(producer)
	orderSvc := order.NewOrderService(eventSvc)

	// Listen for SIGINT and SIGTERM so shutdown is triggered cleanly on container stop or Ctrl+C.
	// Слушаем SIGINT и SIGTERM для корректного завершения при остановке контейнера или Ctrl+C.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("order-service initialized (http=%s, kafka=%v, inventory_grpc=%s)", cfg.HTTPAddr, brokers, cfg.InventoryGRPCAddr)

	<-ctx.Done()

	log.Println("shutdown signal received, cleaning up order-service...")

	// Allow a bounded grace window for in-flight cleanup before exiting.
	// Даем ограниченное окно graceful shutdown на завершение фоновых операций перед выходом.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_ = orderSvc

	<-shutdownCtx.Done()

	log.Println("order-service stopped cleanly")
}
