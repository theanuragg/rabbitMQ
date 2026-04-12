package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/example/rabbitmq/internal/config"
	"github.com/example/rabbitmq/internal/consumer"
	"github.com/example/rabbitmq/internal/health"
	"github.com/example/rabbitmq/internal/publisher"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	cfg := config.Default()

	if len(os.Args) > 1 {
		var err error
		cfg, err = config.Load(os.Args[1])
		if err != nil {
			log.Printf("Failed to load config, using defaults: %v", err)
			cfg = config.Default()
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pub, err := publisher.New(cfg)
	if err != nil {
		log.Fatalf("Failed to create publisher: %v", err)
	}
	defer pub.Close()

	cons := consumer.New(cfg)
	if err := cons.Connect(ctx); err != nil {
		log.Fatalf("Failed to connect consumer: %v", err)
	}
	defer cons.Close()

	healthChecker, err := health.New(cfg)
	if err != nil {
		log.Printf("Failed to create health checker: %v", err)
	} else {
		healthChecker.Start(ctx)
		defer healthChecker.Stop()
	}

	cons.RegisterHandler("test-queue", func(ctx context.Context, msg amqp.Delivery) error {
		log.Printf("Received: %s", string(msg.Body))

		err := pub.Publish(ctx, "test-exchange", "test-routing-key", amqp.Publishing{
			ContentType: "text/plain",
			Body:        []byte("Hello from consumer"),
		})
		if err != nil {
			log.Printf("Failed to publish response: %v", err)
		}

		return nil
	})

	if err := cons.Consume("test-queue", "test-consumer"); err != nil {
		log.Fatalf("Failed to start consuming: %v", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-sigCh:
		fmt.Println("Shutting down...")
	case <-ctx.Done():
	}
}
