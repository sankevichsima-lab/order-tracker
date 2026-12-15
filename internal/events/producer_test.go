package events

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// TestNewProducerAndClose проверяет создание Producer, конфигурацию writer и штатный Close.
func TestNewProducerAndClose(t *testing.T) {
	p := NewProducer([]string{"localhost:9092", "localhost:9093"})
	if p == nil {
		t.Fatal("expected non-nil Producer")
	}
	if p.writer == nil {
		t.Fatal("expected initialized kafka.Writer")
	}
	if _, ok := p.writer.Balancer.(*kafka.Hash); !ok {
		t.Fatalf("expected *kafka.Hash balancer, got %T", p.writer.Balancer)
	}
	if p.writer.WriteTimeout != 5*time.Second {
		t.Fatalf("WriteTimeout = %v, want %v", p.writer.WriteTimeout, 5*time.Second)
	}
	if p.writer.RequiredAcks != kafka.RequireOne {
		t.Fatalf("RequiredAcks = %v, want %v", p.writer.RequiredAcks, kafka.RequireOne)
	}

	if err := p.Close(); err != nil {
		t.Fatalf("unexpected error on Close: %v", err)
	}
}

// TestProducer_NilGuards проверяет безопасное поведение Publish и Close для nil и неинициализированного Producer.
func TestProducer_NilGuards(t *testing.T) {
	env := Envelope{
		EventID:    "evt-1",
		EventType:  TopicOrderCreated,
		OrderID:    "ord-1",
		OccurredAt: time.Now().UTC(),
		Payload:    json.RawMessage(`{"ok":true}`),
	}

	var nilProducer *Producer
	if err := nilProducer.Publish(context.Background(), TopicOrderCreated, env); err == nil || !strings.Contains(err.Error(), "not initialized") {
		t.Fatalf("nil producer Publish: expected not initialized error, got %v", err)
	}
	if err := nilProducer.Close(); err != nil {
		t.Fatalf("nil producer Close: expected nil error, got %v", err)
	}

	uninitProducer := &Producer{}
	if err := uninitProducer.Publish(context.Background(), TopicOrderCreated, env); err == nil || !strings.Contains(err.Error(), "not initialized") {
		t.Fatalf("uninitialized producer Publish: expected not initialized error, got %v", err)
	}
	if err := uninitProducer.Close(); err != nil {
		t.Fatalf("uninitialized producer Close: expected nil error, got %v", err)
	}
}
