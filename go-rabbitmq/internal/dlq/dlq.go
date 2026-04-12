package dlq

import (
	"fmt"
	"sync"

	"github.com/example/rabbitmq/internal/config"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Handler struct {
	cfg     *config.Config
	channel *amqp.Channel
	conn    *amqp.Connection
	mu      sync.Mutex
}

func New(cfg *config.Config) (*Handler, error) {
	if !cfg.DLQ.Enabled {
		return nil, nil
	}

	h := &Handler{cfg: cfg}

	conn, err := amqp.DialConfig(cfg.RabbitMQ.URL, amqp.Config{
		vhost:     cfg.RabbitMQ.VirtualHost,
		heartbeat: cfg.RabbitMQ.Heartbeat,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to connect: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to open channel: %w", err)
	}

	if err := ch.ExchangeDeclare(cfg.DLQ.Exchange, "direct", true, false, false, false, nil); err != nil {
		ch.Close()
		conn.Close()
		return nil, fmt.Errorf("failed to declare exchange: %w", err)
	}

	if _, err := ch.QueueDeclare(cfg.DLQ.Queue, true, false, false, false, nil); err != nil {
		ch.Close()
		conn.Close()
		return nil, fmt.Errorf("failed to declare queue: %w", err)
	}

	if err := ch.QueueBind(cfg.DLQ.Queue, cfg.DLQ.RoutingKey, cfg.DLQ.Exchange, false, nil); err != nil {
		ch.Close()
		conn.Close()
		return nil, fmt.Errorf("failed to bind queue: %w", err)
	}

	h.channel = ch
	h.conn = conn
	return h, nil
}

func (h *Handler) Publish(body []byte, headers amqp.Table) error {
	if h == nil {
		return nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	return h.channel.Publish(
		h.cfg.DLQ.Exchange,
		h.cfg.DLQ.RoutingKey,
		false,
		false,
		amqp.Publishing{
			Body:    body,
			Headers: headers,
		},
	)
}

func (h *Handler) Close() error {
	if h == nil {
		return nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.channel != nil {
		h.channel.Close()
	}
	if h.conn != nil {
		return h.conn.Close()
	}
	return nil
}
