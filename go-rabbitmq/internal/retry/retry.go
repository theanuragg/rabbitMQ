package retry

import (
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	HeaderXDeath       = "x-death"
	HeaderXDeathCount  = "count"
	HeaderXFirstDeath  = "x-first-death-exchange"
	HeaderXLastDeath   = "x-last-death-exchange"
	HeaderXDeathReason = "x-death-reason"
)

type RetryConfig struct {
	MaxRetries int
	Delay      time.Duration
	DLX        string
	RetryQueue string
}

func NewConfig(maxRetries int, delay time.Duration) *RetryConfig {
	return &RetryConfig{
		MaxRetries: maxRetries,
		Delay:      delay,
		DLX:        "dlx",
		RetryQueue: "retry",
	}
}

type RetryTracker struct {
	conf *RetryConfig
}

func NewRetryTracker(conf *RetryConfig) *RetryTracker {
	return &RetryTracker{conf: conf}
}

func (r *RetryTracker) GetRetryCount(headers amqp.Table) int {
	if headers == nil {
		return 0
	}

	xDeath, ok := headers[HeaderXDeath]
	if !ok {
		return 0
	}

	deaths, ok := xDeath.([]interface{})
	if !ok || len(deaths) == 0 {
		return 0
	}

	death, ok := deaths[0].(amqp.Table)
	if !ok {
		return 0
	}

	count, ok := death[HeaderXDeathCount]
	if !ok {
		return 0
	}

	switch c := count.(type) {
	case int64:
		return int(c)
	case int:
		return c
	case float64:
		return int(c)
	}

	return 0
}

func (r *RetryTracker) IsExhausted(headers amqp.Table) bool {
	return r.GetRetryCount(headers) >= r.conf.MaxRetries
}

func (r *RetryTracker) SetupRetryQueue(ch *amqp.Channel, mainQueue, mainExchange string) error {
	retryExchange := mainExchange + ".retry"
	retryQueue := mainQueue + ".retry"
	dlxExchange := r.conf.DLX

	if err := ch.ExchangeDeclare(dlxExchange, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("failed to declare DLX: %w", err)
	}

	if err := ch.ExchangeDeclare(retryExchange, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("failed to declare retry exchange: %w", err)
	}

	args := amqp.Table{
		"x-dead-letter-exchange":    mainExchange,
		"x-message-ttl":             int32(r.conf.Delay.Milliseconds()),
		"x-dead-letter-routing-key": mainQueue,
	}
	_, err := ch.QueueDeclare(retryQueue, true, false, false, false, args)
	if err != nil {
		return fmt.Errorf("failed to declare retry queue: %w", err)
	}

	if err := ch.QueueBind(retryQueue, retryQueue, retryExchange, false, nil); err != nil {
		return fmt.Errorf("failed to bind retry queue: %w", err)
	}

	return nil
}

func (r *RetryTracker) ShouldRetry(headers amqp.Table) bool {
	count := r.GetRetryCount(headers)
	return count < r.conf.MaxRetries
}

func SetupWaitAndRetry(ch *amqp.Channel, mainQueue, dlxName string, ttl time.Duration, maxRetries int) error {
	retryQueue := mainQueue + ".retry"

	dlxArgs := amqp.Table{
		"x-dead-letter-exchange": mainQueue,
		"x-message-ttl":          int32(ttl.Milliseconds()),
	}
	_, err := ch.QueueDeclare(retryQueue, true, false, false, false, dlxArgs)
	if err != nil {
		return fmt.Errorf("failed to declare retry queue: %w", err)
	}

	return nil
}

func DeclareTerminalErrorQueue(ch *amqp.Channel, queueName, dlxName string) error {
	args := amqp.Table{
		"x-dead-letter-exchange": dlxName,
	}
	_, err := ch.QueueDeclare(queueName, true, false, false, false, args)
	if err != nil {
		return fmt.Errorf("failed to declare terminal error queue: %w", err)
	}
	return nil
}
