package connection

import (
	"context"
	"fmt"
	"sync"

	"github.com/example/rabbitmq/internal/config"
	"github.com/example/rabbitmq/internal/reconnect"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Connection struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	mu      sync.RWMutex
	cfg     *config.RabbitMQConfig
	onClose func(error)
}

func New(cfg *config.RabbitMQConfig) (*Connection, error) {
	return &Connection{cfg: cfg}, nil
}

func (c *Connection) Connect(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	conn, err := amqp.DialConfig(c.cfg.URL, amqp.Config{
		vhost:              c.cfg.VirtualHost,
		heartbeat:          c.cfg.Heartbeat,
		connection_timeout: c.cfg.ConnectionTimeout,
		write_timeout:      c.cfg.WriteTimeout,
		read_timeout:       c.cfg.ReadTimeout,
	})
	if err != nil {
		return fmt.Errorf("failed to connect to RabbitMQ: %w", err)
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

func (c *Connection) Channel() *amqp.Channel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.channel
}

func (c *Connection) Conn() *amqp.Connection {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn
}

func (c *Connection) IsClosed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn == nil || c.conn.IsClosed()
}

func (c *Connection) NotifyClose(f func(error)) {
	c.onClose = f
}

func (c *Connection) Close() error {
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

type Manager struct {
	conn  *reconnect.Connection
	mu    sync.RWMutex
	cfg   *config.Config
	conns map[string]*Connection
}

func NewManager(cfg *config.Config) (*Manager, error) {
	return &Manager{cfg: cfg, conns: make(map[string]*Connection)}, nil
}

func (m *Manager) Get(name string) (*Connection, error) {
	m.mu.RLock()
	conn, ok := m.conns[name]
	m.mu.RUnlock()

	if ok {
		return conn, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if conn, ok = m.conns[name]; ok {
		return conn, nil
	}

	connCfg := m.cfg.RabbitMQ
	conn, err := New(&connCfg)
	if err != nil {
		return nil, err
	}

	if err := conn.Connect(context.Background()); err != nil {
		return nil, err
	}

	m.conns[name] = conn
	return conn, nil
}

func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, conn := range m.conns {
		conn.Close()
	}
	return nil
}
