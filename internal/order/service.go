package order

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/sankevichsima-lab/order-tracker/internal/events"
)

type EventPublisher interface {
	Publish(ctx context.Context, topic string, env events.Envelope) error
}

type OrderEventService struct {
	publisher EventPublisher
}

func NewOrderEventService(publisher EventPublisher) *OrderEventService {
	return &OrderEventService{
		publisher: publisher,
	}
}

func (s *OrderEventService) PublishOrderCreated(ctx context.Context, orderID string, payload any) error {
	return s.publishEvent(ctx, events.TopicOrderCreated, orderID, payload)
}

func (s *OrderEventService) PublishOrderCancelled(ctx context.Context, orderID string, payload any) error {
	return s.publishEvent(ctx, events.TopicOrderCancelled, orderID, payload)
}

func newEventID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("evt-%d", time.Now().UTC().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func (s *OrderEventService) publishEvent(ctx context.Context, topic string, orderID string, payload any) error {
	if s == nil || s.publisher == nil {
		return fmt.Errorf("event publisher is not initialized")
	}

	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal event payload: %w", err)
	}

	env := events.Envelope{
		EventID:    newEventID(),
		EventType:  topic,
		OrderID:    orderID,
		OccurredAt: time.Now().UTC(),
		Payload:    rawPayload,
	}

	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := s.publisher.Publish(pubCtx, topic, env); err != nil {
		return fmt.Errorf("publish %s for order %s: %w", topic, orderID, err)
	}

	return nil
}
