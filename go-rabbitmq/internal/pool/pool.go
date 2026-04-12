package pool

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/example/rabbitmq/internal/config"
	"github.com/example/rabbitmq/internal/reconnect"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Channel struct {
	Ch      *amqp.Channel
	conn    *reconnect.Connection
	inUse   bool
	mu      sync.Mutex
	manager *Manager
}

func (c *Channel) Publish(ctx context.Context, exchange, routingKey string, mandatory bool, msg amqp.Publishing) error {
	var err error
	for attempts := 0; attempts < c.manager.cfg.Publisher.RetryAttempts; attempts++ {
		err = c.Ch.PublishWithContext(ctx, exchange, routingKey, mandatory, false, msg)
		if err == nil {
			return nil
		}

		if c.conn.IsClosed() {
			c.mu.Lock()
			if err := c.manager.getConnection(); err != nil {
				c.mu.Unlock()
				return fmt.Errorf("failed to reconnect: %w", err)
			}
			c.mu.Unlock()
		}

		time.Sleep(time.Duration(c.manager.cfg.Publisher.RetryDelayMs) * time.Millisecond)
	}
	return fmt.Errorf("failed to publish after %d attempts: %w", c.manager.cfg.Publisher.RetryAttempts, err)
}

func (c *Channel) Consume(queue string, consumer string, autoAck bool, exclusive bool, noLocal bool, nowait bool, args amqp.Table) (<-chan amqp.Delivery, error) {
	return c.Ch.Consume(queue, consumer, autoAck, exclusive, noLocal, nowait, args)
}

func (c *Channel) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inUse = false
	return nil
}

type Manager struct {
	cfg      *config.Config
	conn     *reconnect.Connection
	channels []*Channel
	mu       sync.Mutex
	connCh   chan *reconnect.Connection
}

func NewManager(cfg *config.Config) (*Manager, error) {
	return &Manager{
		cfg:    cfg,
		connCh: make(chan *reconnect.Connection, cfg.Publisher.PoolSize),
	}, nil
}

func (m *Manager) Connect(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	conn, err := amqp.DialConfig(m.cfg.RabbitMQ.URL, amqp.Config{
		Vhost: m.cfg.RabbitMQ.VirtualHost,
	})
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}

	m.conn = reconnect.New(m.cfg.RabbitMQ.URL, amqp.Config{
		Vhost: m.cfg.RabbitMQ.VirtualHost,
	})

	m.conn.OnReconnect(func(c *amqp.Connection) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.recreateChannels()
	})

	if err := m.conn.Connect(ctx); err != nil {
		return err
	}

	m.connCh <- m.conn

	for i := 0; i < m.cfg.Publisher.PoolSize; i++ {
		ch, err := conn.Channel()
		if err != nil {
			return fmt.Errorf("failed to create channel: %w", err)
		}
		m.channels = append(m.channels, &Channel{
			Ch:      ch,
			conn:    m.conn,
			inUse:   false,
			manager: m,
		})
	}

	return nil
}

func (m *Manager) getConnection() error {
	if err := m.conn.Connect(context.Background()); err != nil {
		return err
	}
	m.connCh <- m.conn
	m.recreateChannels()
	return nil
}

func (m *Manager) recreateChannels() {
	for _, ch := range m.channels {
		newCh := m.conn.Channel()
		if newCh == nil {
			continue
		}
		ch.Ch = newCh
	}
}

func (m *Manager) Get() *Channel {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, ch := range m.channels {
		if !ch.inUse {
			ch.inUse = true
			return ch
		}
	}
	return nil
}

func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, ch := range m.channels {
		if ch.Ch != nil {
			ch.Ch.Close()
		}
	}
	return m.conn.Close()
}
