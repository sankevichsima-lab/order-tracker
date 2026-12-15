package order

import (
	"context"
	"os"
	"testing"
	"time"

	// Используем pgx/v5 — тот же драйвер PostgreSQL, который используется в нашем проекте.
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestPostgreSQLConnectionAndSchema проверяет реальное подключение к базе данных PostgreSQL
// и наличие ключевых таблиц из нашей миграции (orders и order_events).
func TestPostgreSQLConnectionAndSchema(t *testing.T) {
	// Читаем строку подключения (DSN) из переменной окружения TEST_DATABASE_URL.
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		// Если переменная окружения не задана — не валим весь прогон, а аккуратно пропускаем тест.
		t.Skip("TEST_DATABASE_URL is not set; skipping PostgreSQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("failed to create pgxpool: %v", err)
	}
	defer pool.Close()

	// Ping проверяет, что БД действительно доступна и отвечает на запросы.
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("failed to ping postgres: %v", err)
	}

	// Проверяем, что миграция применилась и таблицы orders и order_events существуют в схеме public.
	var ordersExists bool
	err = pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM information_schema.tables
			WHERE table_schema = 'public' AND table_name = 'orders'
			)
	`).Scan(&ordersExists)
	if err != nil {
		t.Fatalf("failed to check orders table: %v", err)
	}
	if !ordersExists {
		t.Fatal("expected table 'orders' to exist in public schema")
	}

	var eventsExists bool
	err = pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM information_schema.tables
			WHERE table_schema = 'public' AND table_name = 'order_events'
		)
	`).Scan(&eventsExists)
	if err != nil {
		t.Fatalf("failed to check order_events table: %v", err)
	}
	if !eventsExists {
		t.Fatal("expected table 'order_events' to exist in public schema")
	}
}
