package exchange

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type ExchangeType string

const (
	TypeDirect  ExchangeType = "direct"
	TypeFanout  ExchangeType = "fanout"
	TypeTopic   ExchangeType = "topic"
	TypeHeaders ExchangeType = "headers"
)

type Exchange struct {
	Name       string
	Type       ExchangeType
	Durable    bool
	AutoDelete bool
	Internal   bool
	NoWait     bool
}

func New(name string, expType ExchangeType) *Exchange {
	return &Exchange{
		Name:       name,
		Type:       expType,
		Durable:    true,
		AutoDelete: false,
		Internal:   false,
		NoWait:     false,
	}
}

func (e *Exchange) Declare(ch *amqp.Channel) error {
	return ch.ExchangeDeclare(
		e.Name,
		string(e.Type),
		e.Durable,
		e.AutoDelete,
		e.Internal,
		e.NoWait,
		nil,
	)
}

func DeclareDefault(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare("amq.topic", "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("failed to declare amq.topic: %w", err)
	}
	if err := ch.ExchangeDeclare("amq.direct", "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("failed to declare amq.direct: %w", err)
	}
	if err := ch.ExchangeDeclare("amq.fanout", "fanout", true, false, false, false, nil); err != nil {
		return fmt.Errorf("failed to declare amq.fanout: %w", err)
	}
	if err := ch.ExchangeDeclare("amq.headers", "headers", true, false, false, false, nil); err != nil {
		return fmt.Errorf("failed to declare amq.headers: %w", err)
	}
	return nil
}

type Binding struct {
	Queue    string
	Exchange string
	Key      string
}

func (b *Binding) Bind(ch *amqp.Channel) error {
	return ch.QueueBind(b.Queue, b.Key, b.Exchange, false, nil)
}

func BindQueue(ch *amqp.Channel, queue, exchange, routingKey string) error {
	return ch.QueueBind(queue, routingKey, exchange, false, nil)
}

func BindQueueWithDLX(ch *amqp.Channel, queue, exchange, routingKey, dlx string) error {
	args := amqp.Table{
		"x-dead-letter-exchange": dlx,
	}
	_, err := ch.QueueDeclare(queue, true, false, false, false, args)
	if err != nil {
		return fmt.Errorf("failed to declare queue: %w", err)
	}
	return ch.QueueBind(queue, routingKey, exchange, false, nil)
}

func BindTopicPattern(ch *amqp.Channel, queue, exchange, pattern string) error {
	args := amqp.Table{}
	_, err := ch.QueueDeclare(queue, true, false, false, false, args)
	if err != nil {
		return fmt.Errorf("failed to declare queue: %w", err)
	}
	return ch.QueueBind(queue, pattern, exchange, false, nil)
}
