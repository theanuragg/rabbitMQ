package health

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/example/rabbitmq/internal/config"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Checker struct {
	cfg      *config.Config
	conn     *amqp.Connection
	channel  *amqp.Channel
	mu       sync.RWMutex
	interval time.Duration
	stopCh   chan struct{}
}

func New(cfg *config.Config) (*Checker, error) {
	c := &Checker{
		cfg:      cfg,
		interval: time.Duration(cfg.Health.CheckIntervalSeconds) * time.Second,
		stopCh:   make(chan struct{}),
	}

	if err := c.Connect(context.Background()); err != nil {
		return nil, err
	}

	return c, nil
}

func (c *Checker) Connect(ctx context.Context) error {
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

	c.conn = conn
	c.channel = ch
	return nil
}

func (c *Checker) IsHealthy() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.conn == nil || c.conn.IsClosed() {
		return false
	}

	_, err := c.channel.QueueDeclarePassive("health-check", true, false, false, false, nil)
	if err != nil {
		return false
	}

	return true
}

func (c *Checker) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-c.stopCh:
				return
			case <-ticker.C:
				if !c.IsHealthy() {
					c.mu.Lock()
					c.Connect(context.Background())
					c.mu.Unlock()
				}
			}
		}
	}()
}

func (c *Checker) Stop() error {
	close(c.stopCh)
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.channel != nil {
		c.channel.Close()
	}
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}
