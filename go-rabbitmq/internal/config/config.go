package config

import (
	"os"
	"strconv"
	"sync"
	"time"
)

type Config struct {
	RabbitMQ  RabbitMQConfig
	Publisher PublisherConfig
	Consumer  ConsumerConfig
	DLQ       DLQConfig
	Health    HealthConfig
	RPC       RPCConfig
}

type RabbitMQConfig struct {
	URL               string
	VirtualHost       string
	Heartbeat         uint16
	ConnectionTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
}

type PublisherConfig struct {
	PoolSize      int
	RetryAttempts int
	RetryDelayMs  int
}

type ConsumerConfig struct {
	PrefetchCount  int
	PrefetchGlobal bool
	AutoAck        bool
}

type DLQConfig struct {
	Enabled    bool
	Exchange   string
	Queue      string
	RoutingKey string
}

type HealthConfig struct {
	CheckIntervalSeconds int
}

type RPCConfig struct {
	TimeoutSeconds      int
	CorrelationIDHeader string
}

var (
	cfg  *Config
	once sync.Once
	mu   sync.Mutex
)

func Load(path string) (*Config, error) {
	mu.Lock()
	defer mu.Unlock()

	once.Do(func() {
		cfg = loadConfig(path)
	})
	return cfg, nil
}

func loadConfig(path string) *Config {
	parse := func(key string) string {
		key = "RABBITMQ_" + key
		if v := os.Getenv(key); v != "" {
			return v
		}
		return ""
	}

	parseInt := func(key string, def int) int {
		if v := parse(key); v != "" {
			if i, err := strconv.Atoi(v); err == nil {
				return i
			}
		}
		return def
	}

	parseDur := func(key string, def int) time.Duration {
		return time.Duration(def) * time.Second
	}

	parseBool := func(key string, def bool) bool {
		if v := parse(key); v != "" {
			return v == "true" || v == "1"
		}
		return def
	}

	return &Config{
		RabbitMQ: RabbitMQConfig{
			URL:               parse("URL"),
			VirtualHost:       parse("VHOST"),
			Heartbeat:         uint16(parseInt("HEARTBEAT", 10)),
			ConnectionTimeout: parseDur("CONNECTION_TIMEOUT", 10),
			ReadTimeout:       parseDur("READ_TIMEOUT", 10),
			WriteTimeout:      parseDur("WRITE_TIMEOUT", 10),
		},
		Publisher: PublisherConfig{
			PoolSize:      parseInt("POOL_SIZE", 10),
			RetryAttempts: parseInt("RETRY_ATTEMPTS", 3),
			RetryDelayMs:  parseInt("RETRY_DELAY_MS", 100),
		},
		Consumer: ConsumerConfig{
			PrefetchCount:  parseInt("PREFETCH_COUNT", 10),
			PrefetchGlobal: parseBool("PREFETCH_GLOBAL", true),
			AutoAck:        parseBool("AUTO_ACK", false),
		},
		DLQ: DLQConfig{
			Enabled:    parseBool("DLQ_ENABLED", true),
			Exchange:   parse("DLQ_EXCHANGE"),
			Queue:      parse("DLQ_QUEUE"),
			RoutingKey: parse("DLQ_ROUTING_KEY"),
		},
		Health: HealthConfig{
			CheckIntervalSeconds: parseInt("HEALTH_CHECK_INTERVAL", 30),
		},
		RPC: RPCConfig{
			TimeoutSeconds:      parseInt("RPC_TIMEOUT", 30),
			CorrelationIDHeader: "correlation_id",
		},
	}
}

func Default() *Config {
	return &Config{
		RabbitMQ: RabbitMQConfig{
			URL:               "amqp://guest:guest@localhost:5672/",
			VirtualHost:       "/",
			Heartbeat:         10,
			ConnectionTimeout: 10 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      10 * time.Second,
		},
		Publisher: PublisherConfig{
			PoolSize:      10,
			RetryAttempts: 3,
			RetryDelayMs:  100,
		},
		Consumer: ConsumerConfig{
			PrefetchCount:  10,
			PrefetchGlobal: true,
			AutoAck:        false,
		},
		DLQ: DLQConfig{
			Enabled:    true,
			Exchange:   "dlx",
			Queue:      "dlq",
			RoutingKey: "dlq",
		},
		Health: HealthConfig{
			CheckIntervalSeconds: 30,
		},
		RPC: RPCConfig{
			TimeoutSeconds:      30,
			CorrelationIDHeader: "correlation_id",
		},
	}
}
