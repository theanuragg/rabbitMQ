package publisher

import (
	"context"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Confirmer struct {
	ch       *amqp.Channel
	delivery uint64
	mu       sync.Mutex
	acks     chan uint64
	nacks    chan uint64
}

func NewConfirmer(ch *amqp.Channel) (*Confirmer, error) {
	c := &Confirmer{
		ch:    ch,
		acks:  make(chan uint64, 1),
		nacks: make(chan uint64, 1),
	}

	if err := ch.Confirm(false); err != nil {
		return nil, fmt.Errorf("failed to enable publisher confirms: %w", err)
	}

	acks, nacks := ch.NotifyConfirm(make(chan uint64, 1), make(chan uint64, 1))
	c.acks = acks
	c.nacks = nacks

	return c, nil
}

func (c *Confirmer) PublishWithConfirm(ctx context.Context, exchange, routingKey string, msg amqp.Publishing) (uint64, error) {
	_, err := c.ch.PublishWithDeferredConfirm(exchange, routingKey, false, false, msg)
	if err != nil {
		return 0, fmt.Errorf("failed to publish: %w", err)
	}

	select {
	case d := <-c.acks:
		return d, nil
	case d := <-c.nacks:
		return d, fmt.Errorf("message rejected by broker")
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (c *Confirmer) Listen() (acks <-chan uint64, nacks <-chan uint64) {
	return c.acks, c.nacks
}

type ConfirmPublisher struct {
	ch        *amqp.Channel
	confirmer *Confirmer
	mu        sync.Mutex
}

func NewConfirmPublisher(ch *amqp.Channel) (*ConfirmPublisher, error) {
	confirmer, err := NewConfirmer(ch)
	if err != nil {
		return nil, err
	}

	return &ConfirmPublisher{
		ch:        ch,
		confirmer: confirmer,
	}, nil
}

func (p *ConfirmPublisher) Publish(ctx context.Context, exchange, routingKey string, msg amqp.Publishing) error {
	_, err := p.confirmer.PublishWithConfirm(ctx, exchange, routingKey, msg)
	return err
}

func (p *ConfirmPublisher) PublishWithRetry(ctx context.Context, exchange, routingKey string, msg amqp.Publishing, attempts int, delay time.Duration) error {
	var err error
	for i := 0; i < attempts; i++ {
		_, err = p.confirmer.PublishWithConfirm(ctx, exchange, routingKey, msg)
		if err == nil {
			return nil
		}
		if i < attempts-1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		}
	}
	return fmt.Errorf("failed after %d attempts: %w", attempts, err)
}
