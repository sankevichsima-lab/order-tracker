package order

import (
	"context"
	"fmt"
	"log"
)

// OrderService coordinates high-level order lifecycle actions via event publishing.
// OrderService координирует высокоуровневые операции жизненного цикла заказа через публикацию событий.
type OrderService struct {
	events *OrderEventService
}

// NewOrderService creates an OrderService backed by the given OrderEventService.
// NewOrderService создает OrderService на базе переданного OrderEventService.
func NewOrderService(events *OrderEventService) *OrderService {
	return &OrderService{
		events: events,
	}
}

// CreateOrder validates inputs and publishes an order.created event for the given order ID.
// CreateOrder валидирует входные данные и публикует событие order.created для указанного ID заказа.
func (s *OrderService) CreateOrder(ctx context.Context, orderID string, payload any) error {
	if orderID == "" {
		return fmt.Errorf("order id must not be empty")
	}

	if s == nil || s.events == nil {
		return fmt.Errorf("order event service is not initialized")
	}

	if err := s.events.PublishOrderCreated(ctx, orderID, payload); err != nil {
		log.Printf("order %s: failed to publish order.created: %v", orderID, err)
		return err
	}

	return nil
}

// CancelOrder validates inputs and publishes an order.cancelled event for the given order ID.
// CancelOrder валидирует входные данные и публикует событие order.cancelled для указанного ID заказа.
func (s *OrderService) CancelOrder(ctx context.Context, orderID string, payload any) error {
	if orderID == "" {
		return fmt.Errorf("order id must not be empty")
	}
	if s == nil || s.events == nil {
		return fmt.Errorf("order event service is not initialized")
	}

	if err := s.events.PublishOrderCancelled(ctx, orderID, payload); err != nil {
		log.Printf("order %s: failed to publish order.cancelled: %v", orderID, err)
		return err
	}

	return nil
}
