package reconnect

import (
	"context"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Connection struct {
	url            string
	config         amqp.Config
	conn           *amqp.Connection
	channel        *amqp.Channel
	mu             sync.RWMutex
	onReconnect    func(*amqp.Connection)
	onConnectError func(error)
	watchCh        chan struct{}
}

func New(url string, cfg amqp.Config) *Connection {
	return &Connection{url: url, config: cfg, watchCh: make(chan struct{})}
}

func (c *Connection) Connect(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	conn, err := amqp.DialConfig(c.url, c.config)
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

	go c.watchReconnect()

	return nil
}

func (c *Connection) watchReconnect() {
	for {
		closeErr := <-c.conn.NotifyClose(make(chan *amqp.Error, 1))
		if closeErr == nil {
			return
		}

		for {
			select {
			case <-c.watchCh:
				return
			case <-time.After(time.Second):
			}

			if err := c.Connect(context.Background()); err != nil {
				if c.onConnectError != nil {
					c.onConnectError(err)
				}
				continue
			}

			if c.onReconnect != nil {
				c.mu.RLock()
				conn := c.conn
				c.mu.RUnlock()
				c.onReconnect(conn)
			}
			break
		}
		break
	}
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

func (c *Connection) Close() error {
	close(c.watchCh)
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

func (c *Connection) OnReconnect(f func(*amqp.Connection)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onReconnect = f
}

func (c *Connection) OnConnectError(f func(error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onConnectError = f
}
