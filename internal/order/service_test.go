package order

import (
	"context"
	"errors"
	"testing"

	// Импортируем наш пакет событий, чтобы использовать общие константы топиков
	// и структуру конверта events.Envelope.
	"github.com/sankevichsima-lab/order-tracker/internal/events"
)

type publishedEvent struct {
	topic string
	env   events.Envelope
}

// mockPublisher — тестовая заглушка (мок) вместо настоящего Kafka-продюсера.
// Она неявно реализует интерфейс EventPublisher, потому что имеет метод Publish с такой же сигнатурой.
type mockPublisher struct {
	published []publishedEvent
	err       error
}

// Publish имитирует отправку события в брокер сообщений.
func (m *mockPublisher) Publish(_ context.Context, topic string, env events.Envelope) error {
	if m.err != nil {
		return m.err
	}

	m.published = append(m.published, publishedEvent{
		topic: topic,
		env:   env,
	})

	return nil
}

// TestOrderService_CreateAndCancelOrder проверяет «счастливый путь» (happy path):
// создание заказа и его отмену при исправно работающем издателе событий.
func TestOrderService_CreateAndCancelOrder(t *testing.T) {
	// 1. Подготовка (Arrange):
	// создаём чистый мок-продюсер без ошибок и собираем поверх него наши сервисы.
	pub := &mockPublisher{}
	eventSvc := NewOrderEventService(pub)
	orderSvc := NewOrderService(eventSvc)

	ctx := context.Background()

	if err := orderSvc.CreateOrder(ctx, "ord-100", map[string]any{"items": 2}); err != nil {
		t.Fatalf("CreateOrder unexpected error: %v", err)
	}

	if len(pub.published) != 1 {
		t.Fatalf("expected 1 published event, got %d", len(pub.published))
	}
	if pub.published[0].topic != events.TopicOrderCreated {
		t.Fatalf("expected topic %q, got %q", events.TopicOrderCreated, pub.published[0].topic)
	}
	if pub.published[0].env.OrderID != "ord-100" {
		t.Fatalf("expected OrderID %q, got %q", "ord-100", pub.published[0].env.OrderID)
	}

	// 4. Действие №2 (Act): отменяем тот же самый заказ.
	if err := orderSvc.CancelOrder(ctx, "ord-100", map[string]any{"reason": "user_request"}); err != nil {
		t.Fatalf("CancelOrder unexpected error: %v", err)
	}

	if len(pub.published) != 2 {
		t.Fatalf("expected 2 published events, got %d", len(pub.published))
	}
	if pub.published[1].topic != events.TopicOrderCancelled {
		t.Fatalf("expected topic %q, got %q", events.TopicOrderCancelled, pub.published[1].topic)
	}
}

// TestOrderService_PublishError проверяет негативный сценарий:
// что произойдёт, если отправка события в Kafka завершится ошибкой.
func TestOrderService_PublishError(t *testing.T) {
	// 1. Подготовка (Arrange):
	// создаём эталонную ошибку и настраиваем мок так, чтобы он всегда её возвращал.
	wantErr := errors.New("kafka unavailable")
	pub := &mockPublisher{err: wantErr}
	orderSvc := NewOrderService(NewOrderEventService(pub))

	err := orderSvc.CreateOrder(context.Background(), "ord-200", nil)

	if err == nil {
		t.Fatal("expected error, got nil")
	}

	if !errors.Is(err, wantErr) {
		t.Fatalf("expected wrapped error %v, got %v", wantErr, err)
	}
}
