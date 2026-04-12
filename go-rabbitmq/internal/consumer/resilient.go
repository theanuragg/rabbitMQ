package consumer

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/example/rabbitmq/internal/retry"
	amqp "github.com/rabbitmq/amqp091-go"
)

type ResilientConfig struct {
	Queue         string
	ConsumerTag   string
	AutoAck       bool
	Exclusive     bool
	NoLocal       bool
	NoWait        bool
	PrefetchCount int
	MaxRetries    int
	RetryDelay    int
	DLX           string
}

func NewResilientConfig(queue string) *ResilientConfig {
	return &ResilientConfig{
		Queue:         queue,
		ConsumerTag:   "consumer",
		AutoAck:       false,
		PrefetchCount: 10,
		MaxRetries:    5,
		RetryDelay:    5000,
		DLX:           "dlx",
	}
}

type ResilientConsumer struct {
	cfg      *ResilientConfig
	conn     *amqp.Connection
	channel  *amqp.Channel
	handler  MessageHandler
	tracker  *retry.RetryTracker
	delivery <-chan amqp.Delivery
	mu       sync.RWMutex
	closed   bool
}

type MessageHandler func(ctx context.Context, msg amqp.Delivery) error

func WithHandler(h MessageHandler) func(*ResilientConsumer) {
	return func(c *ResilientConsumer) {
		c.handler = h
	}
}

func NewResilientConsumer(cfg *ResilientConfig, opts ...func(*ResilientConsumer)) *ResilientConsumer {
	c := &ResilientConsumer{
		cfg:     cfg,
		tracker: retry.NewRetryTracker(retry.NewConfig(cfg.MaxRetries, 0)),
	}

	for _, opt := range opts {
		opt(c)
	}

	return c
}

func (c *ResilientConsumer) Connect(ctx context.Context, url string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	conn, err := amqp.Dial(url)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fmt.Errorf("failed to open channel: %w", err)
	}

	if err := ch.Qos(c.cfg.PrefetchCount, 0, false); err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("failed to set QoS: %w", err)
	}

	c.conn = conn
	c.channel = ch
	return nil
}

func (c *ResilientConsumer) SetupTopology() error {
	ch := c.channel
	queue := c.cfg.Queue

	dlxArgs := amqp.Table{
		"x-dead-letter-exchange": c.cfg.DLX,
	}
	_, err := ch.QueueDeclare(queue, true, false, false, false, dlxArgs)
	if err != nil {
		return fmt.Errorf("failed to declare queue: %w", err)
	}

	if err := ch.QueueBind(queue, queue, "", false, nil); err != nil {
		return fmt.Errorf("failed to bind queue: %w", err)
	}

	return nil
}

func (c *ResilientConsumer) Consume() error {
	c.mu.RLock()
	ch := c.channel
	c.mu.RUnlock()

	del, err := ch.Consume(
		c.cfg.Queue,
		c.cfg.ConsumerTag,
		c.cfg.AutoAck,
		c.cfg.Exclusive,
		c.cfg.NoLocal,
		c.cfg.NoWait,
		nil,
	)
	if err != nil {
		return fmt.Errorf("failed to start consuming: %w", err)
	}

	c.delivery = del
	go c.run()

	return nil
}

func (c *ResilientConsumer) run() {
	for {
		select {
		case msg, ok := <-c.delivery:
			if !ok {
				return
			}
			c.processMessage(msg)
		}
	}
}

func (c *ResilientConsumer) processMessage(msg amqp.Delivery) {
	ctx := context.Background()

	if c.handler == nil {
		log.Printf("no handler configured, acknowledging message")
		msg.Ack(false)
		return
	}

	err := c.handler(ctx, msg)
	if err != nil {
		c.handleFailure(msg, err)
		return
	}

	msg.Ack(false)
	log.Printf("message processed successfully")
}

func (c *ResilientConsumer) handleFailure(msg amqp.Delivery, err error) {
	retryCount := c.tracker.GetRetryCount(msg.Headers)

	if c.tracker.IsExhausted(msg.Headers) {
		log.Printf("message exhausted retries (%d), sending to DLX: %v", retryCount, err)
		msg.Nack(false, false)
		return
	}

	log.Printf("message failed (attempt %d): %v, requeueing", retryCount+1, err)
	msg.Nack(false, true)
}

func (c *ResilientConsumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.closed = true

	if c.channel != nil {
		c.channel.Close()
	}
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

type TopicConsumer struct {
	queue    string
	exchange string
	pattern  string
	conn     *amqp.Connection
	channel  *amqp.Channel
	handler  MessageHandler
	mu       sync.RWMutex
}

func NewTopicConsumer(queue, exchange, pattern string) *TopicConsumer {
	return &TopicConsumer{
		queue:    queue,
		exchange: exchange,
		pattern:  pattern,
	}
}

func (c *TopicConsumer) WithHandler(h MessageHandler) *TopicConsumer {
	c.handler = h
	return c
}

func (c *TopicConsumer) Connect(ctx context.Context, url string) error {
	conn, err := amqp.Dial(url)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fmt.Errorf("failed to open channel: %w", err)
	}

	if err := ch.ExchangeDeclare(c.exchange, "topic", true, false, false, false, nil); err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("failed to declare exchange: %w", err)
	}

	args := amqp.Table{
		"x-dead-letter-exchange": "dlx",
	}
	_, err = ch.QueueDeclare(c.queue, true, false, false, false, args)
	if err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("failed to declare queue: %w", err)
	}

	if err := ch.QueueBind(c.queue, c.pattern, c.exchange, false, nil); err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("failed to bind queue: %w", err)
	}

	c.conn = conn
	c.channel = ch
	return nil
}

func (c *TopicConsumer) Consume() error {
	ch := c.channel

	del, err := ch.Consume(c.queue, " topic-consumer", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("failed to start consuming: %w", err)
	}

	go func() {
		for msg := range del {
			if c.handler != nil {
				c.handler(context.Background(), msg)
			} else {
				msg.Ack(false)
			}
		}
	}()

	return nil
}

func (c *TopicConsumer) Close() error {
	if c.channel != nil {
		c.channel.Close()
	}
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}
