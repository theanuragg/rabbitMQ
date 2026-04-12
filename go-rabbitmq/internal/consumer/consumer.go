package consumer

import (
	"context"
	"fmt"
	"sync"

	"github.com/example/rabbitmq/internal/config"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Consumer struct {
	cfg      *config.Config
	conn     *amqp.Connection
	channel  *amqp.Channel
	delivery <-chan amqp.Delivery
	handlers map[string]Handler
	mu       sync.RWMutex
	closed   bool
}

type Handler func(ctx context.Context, msg amqp.Delivery) error

type Option func(*Consumer)

func WithPrefetch(count int) Option {
	return func(c *Consumer) {
		c.cfg.Consumer.PrefetchCount = count
	}
}

func WithAutoAck(ack bool) Option {
	return func(c *Consumer) {
		c.cfg.Consumer.AutoAck = ack
	}
}

func New(cfg *config.Config, opts ...Option) *Consumer {
	c := &Consumer{
		cfg:      cfg,
		handlers: make(map[string]Handler),
	}

	for _, opt := range opts {
		opt(c)
	}

	return c
}

func (c *Consumer) RegisterHandler(queue string, h Handler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers[queue] = h
}

func (c *Consumer) Connect(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	conn, err := amqp.DialConfig(c.cfg.RabbitMQ.URL, amqp.Config{
		Vhost: c.cfg.RabbitMQ.VirtualHost,
	})
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fmt.Errorf("failed to open channel: %w", err)
	}

	if err := ch.Qos(c.cfg.Consumer.PrefetchCount, 0, c.cfg.Consumer.PrefetchGlobal); err != nil {
		conn.Close()
		return fmt.Errorf("failed to set QoS: %w", err)
	}

	c.conn = conn
	c.channel = ch
	return nil
}

func (c *Consumer) Consume(queue, consumer string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	del, err := c.channel.Consume(
		queue,
		consumer,
		c.cfg.Consumer.AutoAck,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return fmt.Errorf("failed to start consuming: %w", err)
	}

	c.delivery = del
	go c.run()
	return nil
}

func (c *Consumer) run() {
	for {
		select {
		case msg, ok := <-c.delivery:
			if !ok {
				return
			}

			c.mu.RLock()
			handler, ok := c.handlers[msg.RoutingKey]
			c.mu.RUnlock()

			if ok {
				if err := handler(context.Background(), msg); err != nil {
					if !c.cfg.Consumer.AutoAck {
						msg.Nack(false, true)
					}
				} else {
					if !c.cfg.Consumer.AutoAck {
						msg.Ack(false)
					}
				}
			}
		}
	}
}

func (c *Consumer) Close() error {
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
