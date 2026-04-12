package publisher

import (
	"context"
	"fmt"
	"sync"

	"github.com/example/rabbitmq/internal/config"
	"github.com/example/rabbitmq/internal/pool"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Publisher struct {
	cfg    *config.Config
	pool   *pool.Manager
	mu     sync.Mutex
	closed bool
}

func New(cfg *config.Config) (*Publisher, error) {
	p := &Publisher{cfg: cfg}
	if err := p.Connect(context.Background()); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *Publisher) Connect(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	pm, err := pool.NewManager(p.cfg)
	if err != nil {
		return err
	}

	if err := pm.Connect(ctx); err != nil {
		return err
	}

	p.pool = pm
	return nil
}

func (p *Publisher) Publish(ctx context.Context, exchange, routingKey string, msg amqp.Publishing) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.pool == nil {
		return fmt.Errorf("publisher not connected")
	}

	ch := p.pool.Get()
	if ch == nil {
		return fmt.Errorf("no channel available")
	}
	defer ch.Close()

	return ch.Publish(ctx, exchange, routingKey, false, msg)
}

func (p *Publisher) PublishWithConfirm(ctx context.Context, exchange, routingKey string, msg amqp.Publishing) error {
	p.mu.Lock()
	ch := p.pool.Get()
	p.mu.Unlock()

	if ch == nil {
		return fmt.Errorf("no channel available")
	}
	defer ch.Close()

	if err := ch.Ch.Confirm(false); err != nil {
		return fmt.Errorf("failed to enable publisher confirms: %w", err)
	}

	confirms, _ := ch.Ch.NotifyConfirm(make(chan uint64, 1), make(chan uint64, 1))
	confirm := <-confirms

	if confirm == 0 {
		return fmt.Errorf("failed to wait for confirmation")
	}

	if err := ch.Publish(ctx, exchange, routingKey, false, msg); err != nil {
		return err
	}

	if confirm != 0 {
		return nil
	}
	return fmt.Errorf("message not confirmed")
}

func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	if p.pool != nil {
		return p.pool.Close()
	}
	return nil
}
