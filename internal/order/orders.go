package order

import (
	"context"
	"fmt"
	"log"
)

type OrderService struct {
	events *OrderEventService
}

func NewOrderService(events *OrderEventService) *OrderService {
	return &OrderService{
		events: events,
	}
}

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
