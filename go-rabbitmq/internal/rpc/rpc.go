package rpc

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/example/rabbitmq/internal/config"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Client struct {
	cfg         *config.Config
	conn        *amqp.Connection
	channel     *amqp.Channel
	replyQueue  amqp.Queue
	pending     map[string]chan amqp.Delivery
	mu          sync.RWMutex
	timeout     time.Duration
	correlation string
}

func New(cfg *config.Config) (*Client, error) {
	c := &Client{
		cfg:         cfg,
		timeout:     time.Duration(cfg.RPC.TimeoutSeconds) * time.Second,
		correlation: cfg.RPC.CorrelationIDHeader,
		pending:     make(map[string]chan amqp.Delivery),
	}

	if err := c.Connect(context.Background()); err != nil {
		return nil, err
	}

	return c, nil
}

func (c *Client) Connect(ctx context.Context) error {
	conn, err := amqp.DialConfig(c.cfg.RabbitMQ.URL, amqp.Config{
		vhost:     c.cfg.RabbitMQ.VirtualHost,
		heartbeat: c.cfg.RabbitMQ.Heartbeat,
	})
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fmt.Errorf("failed to open channel: %w", err)
	}

	replyQueue, err := ch.QueueDeclare(
		"",
		false,
		false,
		true,
		false,
		nil,
	)
	if err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("failed to declare reply queue: %w", err)
	}

	c.conn = conn
	c.channel = ch
	c.replyQueue = replyQueue

	go c.listen()

	return nil
}

func (c *Client) listen() {
	del, err := c.channel.Consume(
		c.replyQueue.Name,
		"",
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return
	}

	for msg := range del {
		corrID := msg.CorrelationId
		c.mu.RLock()
		ch, ok := c.pending[corrID]
		c.mu.RUnlock()

		if ok {
			select {
			case ch <- msg:
			default:
			}
		}
	}
}

func (c *Client) Call(ctx context.Context, exchange, routingKey string, body []byte) ([]byte, error) {
	corrID := generateCorrelationID()

	c.mu.Lock()
	c.pending[corrID] = make(chan amqp.Delivery, 1)
	ch := c.pending[corrID]
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.pending, corrID)
		c.mu.Unlock()
	}()

	err := c.channel.Publish(
		exchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			CorrelationId: corrID,
			ReplyTo:       c.replyQueue.Name,
			ContentType:   "application/octet-stream",
			Body:          body,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to publish: %w", err)
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ch:
	}

	msg := <-ch
	return msg.Body, nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, ch := range c.pending {
		close(ch)
	}

	if c.channel != nil {
		c.channel.Close()
	}
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func generateCorrelationID() string {
	return fmt.Sprintf("rpc-%d", time.Now().UnixNano())
}
