package events

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// Producer publishes serialized event envelopes to Kafka topics.
// Producer публикует сериализованные конверты событий в топики Kafka.
type Producer struct {
	writer *kafka.Writer
}

// NewProducer creates a Kafka event producer configured with key-hash partitioning.
// NewProducer создает продюсера событий Kafka с партиционированием по хэшу ключа.
func NewProducer(brokers []string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr: kafka.TCP(brokers...),
			// Hash by message key so all events for the same order hit the same partition.
			// Хэшируем ключ сообщения, чтобы события одного заказа попадали в одну партицию.
			Balancer:     &kafka.Hash{},
			WriteTimeout: 5 * time.Second,
			RequiredAcks: kafka.RequireOne,
		},
	}
}

// Publish marshals an event envelope to JSON and writes it to the target Kafka topic.
// Publish сериализует конверт события в JSON и отправляет его в указанный топик Kafka.
func (p *Producer) Publish(ctx context.Context, topic string, env Envelope) error {
	if p == nil || p.writer == nil {
		return fmt.Errorf("producer is not initialized")
	}

	raw, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal event envelope: %w", err)
	}

	msg := kafka.Message{
		Topic: topic,
		Key:   []byte(env.OrderID),
		Value: raw,
		Time:  env.OccurredAt,
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("write kafka message to %s: %w", topic, err)
	}

	return nil
}

// Close flushes and closes the underlying Kafka writer.
// Close завершает работу и закрывает нижележащий writer Kafka.
func (p *Producer) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}
	return p.writer.Close()
}
