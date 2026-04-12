# RabbitMQ Multi-Language Client Library

## Table of Contents

1. [Project Overview](#project-overview)
2. [Directory Structure](#directory-structure)
3. [Architecture Overview](#architecture-overview)
4. [Data Flow Diagram](#data-flow-diagram)
5. [Component Descriptions](#component-descriptions)
   - [Go Implementation](#go-implementation)
   - [Rust Implementation](#rust-implementation)
6. [Configuration](#configuration)
7. [Usage Examples](#usage-examples)
8. [Advanced Features](#advanced-features)

---

## Project Overview

This project provides a comprehensive, production-ready RabbitMQ client implementation in both Go and Rust. It addresses common patterns in message-oriented systems including connection management, publishing, consuming, connection pooling, dead letter queues (DLQ), health monitoring, automatic reconnection, and RPC-style request-response patterns.

The library is designed with the following principles:

- **Reliability**: Automatic reconnection, connection pooling, and retry mechanisms ensure high availability
- **Simplicity**: Clean API abstractions hide the complexity of the AMQP protocol
- **Performance**: Channel pooling and efficient buffer management for high-throughput scenarios
- **Observability**: Health checks and logging for production monitoring
- **Extensibility**: Modular design allows selective use of components

---

## Directory Structure

```
rabbitMQ/
├── README.md                    # This file
├── go-rabbitmq/                 # Go implementation
│   ├── bin/                     # Compiled binaries
│   ├── cmd/                     # Command-line entry points
│   │   └── main.go              # Application entry point
│   ├── internal/                # Internal packages
│   │   ├── config/             # Configuration management
│   │   ├── connection/         # Connection management
│   │   ├── consumer/            # Message consuming
│   │   ├── dlq/                # Dead letter queue handling
│   │   ├── exchange/           # Exchange declarations
│   │   ├── health/             # Health checking
│   │   ├── pool/               # Channel pooling
│   │   ├── publisher/           # Message publishing
│   │   ├── reconnect/          # Reconnection logic
│   │   ├── retry/              # Retry mechanisms
│   │   └── rpc/                # RPC client
│   ├── config.yaml             # Configuration file
│   ├── go.mod                 # Go module dependencies
│   └── go.sum                 # Go checksums
│
└── rust-rabbitmq/              # Rust implementation
    ├── Cargo.toml             # Rust manifest
    ├── Cargo.lock             # Dependency lock file
    ├── config.yaml            # Configuration file
    └── src/                   # Source files
        ├── config.rs          # Configuration management
        ├── consumer.rs       # Message consuming
        ├── dlq.rs           # Dead letter queue handling
        ├── health.rs         # Health checking
        ├── lib.rs            # Library entry point
        ├── main.rs           # Binary entry point
        ├── pool.rs           # Channel pooling
        ├── publisher.rs      # Message publishing
        ├── reconnect.rs       # Reconnection logic
        └── rpc.rs            # RPC client
```

---

## Architecture Overview

The project follows a layered architecture pattern with each layer having distinct responsibilities:

### Layer 1: Connection Management

The lowest layer handles the raw AMQP connection lifecycle. It manages:

- TCP connection establishment to the RabbitMQ broker
- Authentication and virtual host selection
- Heartbeat configuration for connection keep-alive
- Connection closure detection

### Layer 2: Channel Management

Channels provide a lightweight communication path within a connection. Each channel can have its own:

- Quality of Service (QoS) settings (prefetch count)
- Consumer tags
- Transactional mode

The channel pool maintains multiple channels to preventchannel exhaustion and enables parallel message processing.

### Layer 3: Protocol Operations

This layer implements the core AMQP operations:

- Exchange declaration and binding
- Queue declaration and binding
- Message publishing
- Message consuming
- Publisher confirms

### Layer 4: High-Level Abstractions

The top layer provides production-ready abstractions:

- Dead Letter Queue (DLQ) handler for failed messages
- Health checker for monitoring connection status
- Reconnection client with automatic recovery
- RPC client for request-response patterns

---

## Data Flow Diagram

### Overall System Architecture

```mermaid
flowchart TD
    subgraph External
        App[Application]
    end
    
    subgraph "Go Implementation"
        GoConfig[config package]
        GoConn[connection package]
        GoPool[pool package]
        GoPub[publisher package]
        GoCons[consumer package]
        GoDLQ[dlq package]
        GoHealth[health package]
        GoRecon[reconnect package]
        GoRPC[rpc package]
        GoRetry[retry package]
        GoExchange[exchange package]
    end
    
    subgraph "Rust Implementation"
        RustConfig[config module]
        RustPool[pool module]
        RustPub[publisher module]
        RustCons[consumer module]
        RustDLQ[dlq module]
        RustHealth[health module]
        RustRecon[reconnect module]
        RustRPC[rpc module]
    end
    
    subgraph "RabbitMQ Broker"
        RMQ[RabbitMQ Server]
        Exchange[Exchanges]
        Queue[Queues]
        DLQ[Dead Letter Queue]
    end
    
    App --> GoConfig
    App --> GoConn
    App --> GoPool
    App --> GoPub
    App --> GoCons
    
    App --> RustConfig
    App --> RustPool
    App --> RustPub
    App --> RustCons
    
    GoPool --> GoConn
    GoPub --> GoPool
    GoCons --> GoDLQ
    GoDLQ --> GoConn
    GoHealth --> GoConn
    GoRecon --> GoConn
    GoRPC --> GoConn
    GoRetry --> GoExchange
    
    RustPool --> RustConfig
    RustPub --> RustPool
    RustCons --> RustDLQ
    RustDLQ --> RustConfig
    RustHealth --> RustConfig
    RustRecon --> RustConfig
    RustRPC --> RustConfig
    
    GoConn --> RMQ
    RustConfig --> RMQ
    
    RMQ --> Exchange
    RMQ --> Queue
    RMQ --> DLQ
```

### Message Publishing Flow

```mermaid
flowchart TD
    subgraph Publisher
        Start[Start Publish]
        Check[Check Pool]
        GetCh[Get Channel]
        Retry[Retry Logic]
        Publish[Publish Message]
        Confirm[Publisher Confirm]
        Success[Success]
        Fail[Failure]
    end
    
    subgraph "Connection Pool"
        Pool[Pool Manager]
        Ch1[Channel 1]
        Ch2[Channel 2]
        ChN[Channel N]
    end
    
    subgraph RabbitMQ
        Exchange[Exchange]
        Queue[Queue]
        Consumer[Consumer]
    end
    
    Start --> Check
    Check --> GetCh
    GetCh --> Pool
    Pool --> Ch1
    Pool --> Ch2
    Pool --> ChN
    
    Retry --> Publish
    Publish --> Confirm
    Confirm --> Exchange
    
    Exchange --> Queue
    Queue --> Consumer
    
    Confirm -->|ACK| Success
    Confirm -->|NACK| Fail
    Fail --> Retry
    
    Retry -->|Attempts exhausted| Fail
```

### Message Consuming Flow

```mermaid
flowchart TD
    subgraph Consumer
        Start[Start Consuming]
        Connect[Connect]
        Declare[Declare Queue]
        QoS[Set QoS]
        Consume[Basic Consume]
        Receive[Receive Delivery]
        Process[Process Message]
        Ack[Ack/Nack]
    end
    
    subgraph "Message Processing"
        Handler[Message Handler]
        Error[Error Handling]
        DLQ[Send to DLQ]
    end
    
    subgraph RabbitMQ
        Queue[Queue]
    end
    
    Start --> Connect
    Connect --> Declare
    Declare --> QoS
    QoS --> Consume
    Consume --> Queue
    
    Queue --> Receive
    Receive --> Handler
    Handler --> Process
    Process -->|Success| Ack
    Process -->|Error| Error
    Error --> DLQ
    DLQ -->|Max retries| DeadLetter[Dead Letter Queue]
    DLQ -->|Retry| Queue
    
    Ack --> Queue
```

### Connection and Reconnection Flow

```mermaid
flowchart TD
    subgraph Reconnection
        Start[Initial Connect]
        Established[Connection Established]
        Watch[Watch Connection]
        DetectFail[Detect Failure]
        Reconnect[Attempt Reconnect]
        MaxRetry[Max Retries]
        Success[Restore Connection]
        Failed[Connection Failed]
    end
    
    subgraph "Reconnection Strategy"
        Wait1[Wait 1s]
        Wait2[Wait 2s]
        Wait3[Wait 3s]
        Wait4[Wait 4s]
        Wait5[Wait 5s]
    end
    
    subgraph RabbitMQ
        RMQ[RabbitMQ Server]
    end
    
    Start --> Established
    Established --> Watch
    
    Watch --> DetectFail
    DetectFail -->|Connected| Watch
    DetectFail -->|Disconnected| Reconnect
    
    Reconnect --> Wait1
    Wait1 -->|Fail| Wait2
    Wait2 -->|Fail| Wait3
    Wait3 -->|Fail| Wait4
    Wait4 -->|Fail| Wait5
    Wait5 -->|Fail| MaxRetry
    
    Wait1 -->|Success| Success
    Wait2 -->|Success| Success
    Wait3 -->|Success| Success
    Wait4 -->|Success| Success
    Wait5 -->|Success| Success
    
    MaxRetry --> Failed
    Success --> RMQ
    RMQ --> Watch
```

### Channel Pool Architecture

```mermaid
flowchart TD
    subgraph "Channel Pool Manager"
        PM[Pool Manager]
        Get[Get Channel]
        Release[Release Channel]
        Recreate[Recreate Channels]
    end
    
    subgraph Channels
        Ch1[Channel 1<br/>inUse: false]
        Ch2[Channel 2<br/>inUse: true]
        Ch3[Channel 3<br/>inUse: false]
        Ch4[Channel 4<br/>inUse: false]
        Ch5[Channel N<br/>inUse: false]
    end
    
    subgraph Connection
        Conn[AMQP Connection]
    end
    
    subgraph RabbitMQ
        RMQ[RabbitMQ Broker]
    end
    
    PM --> Get
    Get --> Ch1
    Get --> Ch2
    Get --> Ch3
    Get --> Ch4
    Get --> Ch5
    
    Release --> Ch1
    Release --> Ch2
    Release --> Ch3
    Release --> Ch4
    Release --> Ch5
    
    Ch1 --> Conn
    Ch2 --> Conn
    Ch3 --> Conn
    Ch4 --> Conn
    Ch5 --> Conn
    
    Conn --> RMQ
    
    Reconnect --> Recreate
    Recreate --> Ch1
    Recreate --> Ch2
    Recreate --> Ch3
    Recreate --> Ch4
    Recreate --> Ch5
```

### Dead Letter Queue Flow

```mermaid
flowchart TD
    subgraph "Message Processing"
        Publish[Publish Message]
        Consume[Consume Message]
        Process[Process Message]
        Success[Success - Ack]
        Failure[Failure - Nack]
    end
    
    subgraph "Retry Logic"
        CheckRetry[Check Retry Count]
        RetryQueue[Route to Retry Queue]
        Wait[Wait with TTL]
        BackToMain[Back to Main Queue]
    end
    
    subgraph "DLQ Handling"
        CheckExhausted[Check Max Retries]
        ToDLQ[Route to DLQ]
        DLQStore[Store in DLQ]
    end
    
    subgraph RabbitMQ
        MainQueue[Main Queue]
        RetryQueue[Retry Queue<br/>TTL: 5s]
        DLQ[Dead Letter Queue]
    end
    
    Publish --> MainQueue
    MainQueue --> Consume
    Consume --> Process
    
    Process -->|Error| CheckRetry
    CheckRetry -->|Not exhausted| RetryQueue
    RetryQueue --> Wait
    Wait --> BackToMain
    BackToMain --> MainQueue
    
    CheckRetry -->|Exhausted| CheckExhausted
    CheckExhausted --> ToDLQ
    ToDLQ --> DLQStore
    DLQStore --> DLQ
    
    Process -->|Success| Success
```

### RPC Request-Response Flow

```mermaid
flowchart TD
    subgraph "RPC Client"
        Start[RPC Call]
        GenerateCorr[Generate Correlation ID]
        CreateChannel[Create Reply Channel]
        Publish[Publish Request]
        Wait[Wait for Response]
        Timeout[Check Timeout]
        Success[Return Response]
        Fail[Return Error]
    end
    
    subgraph "Reply Handling"
        ReplyQueue[Reply Queue]
        Listen[Listen on Reply Queue]
        Match[Match Correlation ID]
        Deliver[Deliver to Waiter]
    end
    
    subgraph RabbitMQ
        RequestExchange[Request Exchange]
        RequestQueue[Request Queue]
        ReplyQueueDef[Reply Queue<br/>Exclusive]
    end
    
    Start --> GenerateCorr
    GenerateCorr --> CreateChannel
    CreateChannel --> Publish
    
    Publish --> RequestExchange
    RequestExchange --> RequestQueue
    RequestQueue --> Listen
    
    Listen --> Match
    Match --> Deliver
    Deliver --> ReplyQueue
    
    ReplyQueue --> Wait
    Wait -->|Response received| Success
    Wait -->|Timeout| Timeout
    Timeout --> Fail
```

### Health Check Flow

```mermaid
flowchart TD
    subgraph "Health Checker"
        Start[Start Health Check]
        Check[Perform Health Check]
        Passive[Passive Queue Declare]
        Test[Test Channel]
        Close[Close Test Channel]
    end
    
    subgraph "Health Status"
        Healthy[Healthy]
        Unhealthy[Unhealthy]
        Reconnect[Attempt Reconnect]
    end
    
    subgraph "Timer"
        Ticker[Ticker Ticks]
        Interval[Every 30s]
    end
    
    subgraph RabbitMQ
        RMQ[RabbitMQ Server]
    end
    
    Start --> Ticker
    Ticker --> Interval
    Interval --> Check
    
    Check --> Passive
    Passive --> RMQ
    RMQ --> Test
    
    Test -->|Success| Healthy
    Test -->|Fail| Unhealthy
    
    Unhealthy --> Reconnect
    Reconnect -->RMQ
```

---

## Component Descriptions

---

### Go Implementation

#### 1. Configuration (`internal/config`)

The configuration package provides centralized configuration management with support for environment variable overrides.

**Key Types:**

- `Config`: Root configuration structure containing all sub-configurations
- `RabbitMQConfig`: Connection settings (URL, virtual host, heartbeat, timeouts)
- `PublisherConfig`: Publishing settings (pool size, retry attempts, retry delay)
- `ConsumerConfig`: Consumer settings (prefetch count, prefetch global, auto ack)
- `DLQConfig`: Dead letter queue settings (enabled, exchange, queue, routing key)
- `HealthConfig`: Health check settings (check interval)
- `RPCConfig`: RPC settings (timeout, correlation header)

**Configuration Precedence:**

1. Environment variables (highest priority)
2. Default values (lowest priority)

**Environment Variable Naming Convention:**

```
RABBITMQ_URL
RABBITMQ_VHOST
RABBITMQ_HEARTBEAT
RABBITMQ_CONNECTION_TIMEOUT
RABBITMQ_POOL_SIZE
RABBITMQ_RETRY_ATTEMPTS
RABBITMQ_DLQ_ENABLED
RABBITMQ_HEALTH_CHECK_INTERVAL
RABBITMQ_RPC_TIMEOUT
```

**Example:**

```go
cfg, err := config.Load("/path/to/config.yaml")
if err != nil {
    log.Fatal(err)
}

// Or use default configuration
cfg := config.Default()
```

**Detailed Behavior:**

- Uses `sync.Once` to ensure configuration is only loaded once
- Thread-safe access to loaded configuration
- Parses integer values with error handling
- Supports boolean environment variables ("true", "1", "false", "0")
- Duration values are parsed as seconds

---

#### 2. Connection Management (`internal/connection`)

The connection package provides low-level connection management with channel abstraction.

**Key Types:**

- `Connection`: Wraps AMQP connection and channel with thread-safe access
- `Manager`: Manages multiple named connections

**Features:**

- Thread-safe connection access using `sync.RWMutex`
- Automatic channel creation on connect
- Close notification callbacks
- Connection state checking with `IsClosed()`

**Example:**

```go
conn, err := connection.New(&cfg.RabbitMQ)
if err != nil {
    return err
}

if err := conn.Connect(context.Background()); err != nil {
    return err
}

ch := conn.Channel()
```

**Detailed Behavior:**

- `Connect()` establishes TCP connection and opens a channel
- `Channel()` returns the underlying AMQP channel (thread-safe read)
- `Conn()` returns the underlying AMQP connection (thread-safe read)
- `IsClosed()` checks if connection is closed
- `NotifyClose()` registers a callback for close events

---

#### 3. Publisher (`internal/publisher`)

The publisher package handles message publishing with channel pooling.

**Key Types:**

- `Publisher`: Main publisher struct with pool integration

**Features:**

- Automatic pool integration
- Publisher confirms support
- Thread-safe publishing
- Automatic reconnection handling

**Example:**

```go
pub, err := publisher.New(cfg)
if err != nil {
    return err
}

msg := amqp.Publishing{
    ContentType:  "application/json",
    Body:       []byte(`{"key": "value"}`),
    DeliveryMode: amqp.Persistent,
}

err := pub.Publish(ctx, "exchange", "routing.key", msg)
```

**Detailed Behavior:**

1. Acquires channel from pool
2. Publishes message to exchange
3. Returns channel to pool
4. Handles connection errors with retry logic

**Publisher Confirms:**

```go
err := pub.PublishWithConfirm(ctx, "exchange", "routing.key", msg)
// Wait for broker acknowledgment
```

---

#### 4. Consumer (`internal/consumer`)

The consumer package provides message consuming with handler registration.

**Key Types:**

- `Consumer`: Main consumer struct
- `Handler`: Message handler function type
- `Option`: Functional options for consumer configuration

**Features:**

- Handler registration per queue/routing key
- Configurable QoS (prefetch count)
- Automatic acknowledgment control
- Background message processing

**Example:**

```go
cons := consumer.New(cfg)
cons.RegisterHandler("my-queue", func(ctx context.Context, msg amqp.Delivery) error {
    fmt.Printf("Received: %s\n", msg.Body)
    return nil
})

if err := cons.Connect(ctx); err != nil {
    return err
}

if err := cons.Consume("my-queue", "my-consumer"); err != nil {
    return err
}
```

**Detailed Behavior:**

1. Connects to RabbitMQ with configuration
2. Opens channel and sets QoS
3. Registers delivery handler
4. Starts background consumer goroutine
5. For each message:
   - Looks up handler by routing key
   - Executes handler
   - Acks on success, nacks on failure (requeue for retry)

**Options:**

```go
consumer.WithPrefetch(100)
consumer.WithAutoAck(false)
```

---

#### 5. Pool (`internal/pool`)

The pool package provides channel pooling for high-throughput scenarios.

**Key Types:**

- `Channel`: Wrapper around AMQP channel with pool reference
- `Manager`: Pool manager maintaining channel collection

**Features:**

- Configurable pool size
- Automatic reconnection with channel recreation
- In-use tracking
- Retry logic on publish failures

**Example:**

```go
pm, err := pool.NewManager(cfg)
if err := pm.Connect(ctx); err != nil {
    return err
}

ch := pm.Get()
// Use channel...
ch.Close()
```

**Detailed Behavior:**

1. Creates specified number of channels on connect
2. `Get()` returns first available unused channel
3. `Close()` marks channel as available (not closed!)
4. On reconnection, recreates all channels

**Retry Logic:**

```go
for attempts := 0; attempts < maxRetries; attempts++ {
    err = ch.Publish(...)
    if err == nil {
        return nil
    }
    if conn.IsClosed() {
        // Reconnect and retry
    }
    time.Sleep(delay)
}
```

---

#### 6. DLQ (`internal/dlq`)

The DLQ package handles dead letter queue operations.

**Key Types:**

- `Handler`: DLQ handler with connection and channel

**Features:**

- Conditional initialization (can be disabled)
- Automatic exchange and queue declaration
- Header preservation for debugging

**Example:**

```go
dlq, err := dlq.New(cfg)
if err != nil {
    return err
}

if dlq != nil {
    err := dlq.Publish(body, headers)
}
```

**Detailed Behavior:**

1. Checks if DLQ is enabled in configuration
2. Connects and opens channel
3. Declares DLX (dead letter exchange)
4. Declares DLQ (dead letter queue)
5. Binds queue to exchange

**Queue Setup:**

```go
ch.ExchangeDeclare("dlx", "direct", true, false, false, false, nil)
ch.QueueDeclare("dlq", true, false, false, false, nil)
ch.QueueBind("dlq", "dlq", "dlx", false, nil)
```

---

#### 7. Reconnect (`internal/reconnect`)

The reconnect package provides automatic reconnection with configurable callbacks.

**Key Types:**

- `Connection`: Reconnecting connection wrapper

**Features:**

- Automatic connection monitoring
- Configurable reconnection callbacks
- Connection close detection
- Error callbacks

**Example:**

```go
conn := reconnect.New(url, amqp.Config{Vhost: "/"})
conn.OnReconnect(func(c *amqp.Connection) {
    log.Println("Reconnected!")
})

conn.OnConnectError(func(err error) {
    log.Printf("Connection error: %v", err)
})
```

**Detailed Behavior:**

1. Connects to RabbitMQ
2. Starts background watch goroutine
3. On close error, attempts reconnection in a loop
4. Calls `onReconnect` callback on successful reconnection
5. Calls `onConnectError` callback on each failed attempt

**Reconnection Strategy:**

```go
for {
    select {
    case <-watchCh:
        return
    case <-time.After(time.Second):
        if err := Connect(ctx); err != nil {
            if onConnectError != nil {
                onConnectError(err)
            }
            continue
        }
        if onReconnect != nil {
            onReconnect(conn)
        }
        break
    }
}
```

---

#### 8. RPC (`internal/rpc`)

The RPC package provides request-response pattern over RabbitMQ.

**Key Types:**

- `Client`: RPC client with pending requests tracking

**Features:**

- Correlation ID based request matching
- Exclusive reply queue per client
- Configurable timeout
- Thread-safe pending request tracking

**Example:**

```go
client, err := rpc.New(cfg)
if err != nil {
    return err
}

response, err := client.Call(ctx, "exchange", "routing-key", []byte("request"))
```

**Detailed Behavior:**

1. Creates exclusive reply queue on connect
2. Starts background listener for responses
3. For each call:
   - Generates unique correlation ID
   - Registers pending channel
   - Publishes with correlation ID and reply-to
   - Waits for response or timeout
4. Cleans up pending request on response or timeout

**Request Flow:**

```go
corrID := generateCorrelationID()
pending[corrID] = make(chan Delivery, 1)

channel.Publish(exchange, routingKey, false, false, Publishing{
    CorrelationId: corrID,
    ReplyTo:     replyQueue.Name,
    Body:        body,
})

select {
case <-ctx.Done():
    return nil, ctx.Err()
case msg := <-pending[corrID]:
    return msg.Body, nil
}
```

---

#### 9. Health (`internal/health`)

The health package provides connection health checking.

**Key Types:**

- `Checker`: Health checker with monitoring

**Features:**

- Passive queue declaration for health checks
- Configurable check interval
- Background health monitoring
- Automatic reconnection on failure

**Example:**

```go
checker, err := health.New(cfg)
if err != nil {
    return err
}

if checker.IsHealthy() {
    fmt.Println("Connection is healthy")
}

checker.Start(ctx)
```

**Detailed Behavior:**

1. Connects and opens channel on creation
2. `IsHealthy()` performs passive queue declare
3. `Start()` runs background goroutine with ticker
4. On health check failure, attempts reconnection

**Health Check:**

```go
_, err := ch.QueueDeclarePassive("health-check", true, false, false, false, nil)
return err == nil
```

---

#### 10. Exchange (`internal/exchange`)

The exchange package provides exchange declaration and binding helpers.

**Key Types:**

- `Exchange`: Exchange configuration
- `ExchangeType`: Type constants (direct, fanout, topic, headers)
- `Binding`: Queue binding configuration

**Features:**

- Type-safe exchange declarations
- Default exchange declarations
- Queue binding helpers
- DLX (dead letter exchange) support

**Example:**

```go
exchange.DeclareDefault(ch)

// Declare custom exchange
ex := exchange.New("my-exchange", exchange.TypeTopic)
ex.Declare(ch)

// Declare queue with DLX
exchange.BindQueueWithDLQ(ch, "my-queue", "my-exchange", "my-key", "dlx")
```

---

#### 11. Retry (`internal/retry`)

The retry package provides retry mechanism helpers using RabbitMQ features.

**Key Types:**

- `RetryConfig`: Retry configuration
- `RetryTracker`: Tracks retry count from message headers

**Features:**

- Retry count tracking via x-death header
- Retry queue setup with TTL
- Max retry exhaustion detection
- Terminal error queue declaration

**Example:**

```go
tracker := retry.NewRetryTracker(&retry.RetryConfig{
    MaxRetries: 3,
    Delay:    5 * time.Second,
})

count := tracker.GetRetryCount(msg.Headers)
if tracker.IsExhausted(msg.Headers) {
    // Send to DLQ
}
```

**Retry Headers:**

```go
x-death: [
    {
        count: 1,
        "x-first-death-exchange": "exchange",
        "x-last-death-exchange": "exchange",
        "x-death-reason": "rejected"
    }
]
```

---

### Rust Implementation

#### 1. Configuration (`src/config.rs`)

The configuration module provides YAML-based configuration with serde.

**Key Types:**

- `Config`: Root configuration
- `RabbitMQConfig`: Connection settings
- `PublisherConfig`: Publishing settings
- `ConsumerConfig`: Consumer settings
- `DLQConfig`: DLQ settings
- `HealthConfig`: Health settings
- `RPCConfig`: RPC settings

**Example:**

```rust
let config = Config::load("config.yaml")?;
```

**Detailed Behavior:**

- Uses serde_yaml for loading
- Provides default values via functions
- Implements Default trait for all sub-configs

---

#### 2. Publisher (`src/publisher.rs`)

The publisher module provides async publishing with the lapin crate.

**Key Types:**

- `Publisher`: Clone-able publisher
- `PublisherError`: Error type

**Example:**

```rust
let publisher = Publisher::new(config).await?;
publisher.publish("exchange", "routing.key", b"message").await?;
```

**Detailed Behavior:**

- Uses async/await with tokio
- Clone-able due to channel stored internally
- Handles connection and channel creation

---

#### 3. Consumer (`src/consumer.rs`)

The consumer module provides message consuming.

**Key Types:**

- `ConsumerClient`: Consumer client
- `ConsumerError`: Error type

**Example:**

```rust
let mut consumer = ConsumerClient::new(config);
consumer.connect().await?;
```

**Detailed Behavior:**

- Stores connection and channel optionally
- Uses RwLock for running state
- Close method gracefully shuts down

---

#### 4. Pool (`src/pool.rs`)

The pool module provides channel pooling.

**Key Types:**

- `Pool`: Channel pool
- `PoolError`: Error type

**Example:**

```rust
let pool = Pool::new(config).await?;
let channel = pool.get_channel().await;
```

**Detailed Behavior:**

- Pre-creates configured number of channels
- Uses RwLock for channel storage
- Returns first channel (round-robin potential)

---

#### 5. DLQ (`src/dlq.rs`)

The DLQ module handles dead letter queues.

**Key Types:**

- `DLQHandler`: DLQ handler
- `DLQError`: Error type

**Example:**

```rust
let dlq = DLQHandler::new(config).await?;
if dlq.enabled {
    dlq.publish(body, None).await?;
}
```

**Detailed Behavior:**

- Checks if enabled before connecting
- Declares exchange, queue, and binding
- Publishes to DLQ with optional headers

---

#### 6. Reconnect (`src/reconnect.rs`)

The reconnect module provides automatic reconnection.

**Key Types:**

- `ReconnectClient`: Reconnecting client
- `ReconnectError`: Error type

**Example:**

```rust
let client = ReconnectClient::new(url).await?;
```

**Detailed Behavior:**

- Starts background reconnect watcher
- Checks connection status every 5 seconds
- Attempts reconnection up to 5 times

---

#### 7. RPC (`src/rpc.rs`)

The RPC module provides request-response pattern.

**Key Types:**

- `RPCClient`: RPC client
- `RPCError`: Error type

**Example:**

```rust
let client = RPCClient::new(config).await?;
let response = client.call("exchange", "key", b"request").await?;
```

**Detailed Behavior:**

- Creates exclusive reply queue
- Uses uuid for correlation IDs
- HashMap for pending requests
- Timeout with tokio select

---

#### 8. Health (`src/health.rs`)

The health module provides health checking.

**Key Types:**

- `HealthChecker`: Health checker
- `HealthError`: Error type

**Example:**

```rust
let checker = HealthChecker::new(config).await?;
let is_healthy = checker.is_healthy().await;
```

**Detailed Behavior:**

- Connects on creation
- Checks connection status
- Starts background monitoring with interval

---

## Configuration

### YAML Configuration Format

```yaml
rabbitmq:
  url: "amqp://guest:guest@localhost:5672/"
  virtual_host: "/"
  heartbeat: 10
  connection_timeout: 10
  read_timeout: 10
  write_timeout: 10

publisher:
  pool_size: 10
  retry_attempts: 3
  retry_delay_ms: 100

consumer:
  prefetch_count: 10
  prefetch_global: true
  auto_ack: false

dlq:
  enabled: true
  exchange: "dlx"
  queue: "dlq"
  routing_key: "dlq"

health:
  check_interval_seconds: 30

rpc:
  timeout_seconds: 30
  correlation_id_header: "correlation_id"
```

### Default Values

| Field | Default |
|-------|--------|
| rabbitmq.url | amqp://guest:guest@localhost:5672/ |
| rabbitmq.virtual_host | / |
| rabbitmq.heartbeat | 10 |
| rabbitmq.timeout | 10 |
| publisher.pool_size | 10 |
| publisher.retry_attempts | 3 |
| publisher.retry_delay_ms | 100 |
| consumer.prefetch_count | 10 |
| consumer.prefetch_global | true |
| consumer.auto_ack | false |
| dlq.enabled | true |
| dlq.exchange | dlx |
| dlq.queue | dlq |
| dlq.routing_key | dlq |
| health.check_interval_seconds | 30 |
| rpc.timeout_seconds | 30 |

---

## Usage Examples

### Go Examples

#### Basic Publishing

```go
package main

import (
    "context"
    "log"

    "github.com/example/rabbitmq/internal/config"
    "github.com/example/rabbitmq/internal/publisher"
    amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
    cfg := config.Default()

    pub, err := publisher.New(cfg)
    if err != nil {
        log.Fatal(err)
    }
    defer pub.Close()

    ctx := context.Background()
    msg := amqp.Publishing{
        ContentType: "application/json",
        Body:      []byte(`{"message": "hello"}`),
    }

    if err := pub.Publish(ctx, "my-exchange", "my-routing-key", msg); err != nil {
        log.Fatal(err)
    }

    log.Println("Message published successfully")
}
```

#### Basic Consuming

```go
package main

import (
    "context"
    "log"

    "github.com/example/rabbitmq/internal/config"
    "github.com/example/rabbitmq/internal/consumer"
)

func main() {
    cfg := config.Default()

    cons := consumer.New(cfg)
    cons.RegisterHandler("my-queue", func(ctx context.Context, msg amqp.Delivery) error {
        log.Printf("Received: %s", msg.Body)
        return nil
    })

    if err := cons.Connect(context.Background()); err != nil {
        log.Fatal(err)
    }

    if err := cons.Consume("my-queue", "my-consumer"); err != nil {
        log.Fatal(err)
    }

    log.Println("Consumer started, press Ctrl+C to exit")
    <-make(chan struct{})
}
```

#### RPC Client

```go
package main

import (
    "context"
    "log"

    "github.com/example/rabbitmq/internal/config"
    "github.com/example/rabbitmq/internal/rpc"
)

func main() {
    cfg := config.Default()

    client, err := rpc.New(cfg)
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    ctx := context.Background()
    response, err := client.Call(ctx, "exchange", "routing-key", []byte("request"))
    if err != nil {
        log.Fatal(err)
    }

    log.Printf("Response: %s", response)
}
```

---

### Rust Examples

#### Basic Publishing

```rust
use rust_rabbitmq::{Config, Publisher};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load("config.yaml")?;
    let publisher = Publisher::new(config).await?;

    publisher
        .publish("exchange", "routing.key", b"hello world")
        .await?;

    Ok(())
}
```

#### Basic Consuming

```rust
use rust_rabbitmq::{Config, ConsumerClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load("config.yaml")?;
    let mut consumer = ConsumerClient::new(config);

    consumer.connect().await?;

    println!("Consumer connected");
    Ok(())
}
```

---

## Advanced Features

### 1. Publisher Confirms

Publisher confirms provide delivery acknowledgment from the broker.

```go
err := pub.PublishWithConfirm(ctx, "exchange", "key", msg)
// Blocks until broker acknowledges
```

### 2. Dead Letter Queues with Retry

The retry mechanism uses TTL and DLX for delayed retry:

1. Message fails processing
2. Nack with requeue=false
3. Message routed to retry queue
4. Retry queue has TTL (e.g., 5 seconds)
5. After TTL, message returns to main queue
6. Maximum retries tracked in x-death header

### 3. Connection Pooling

Multiple channels prevent channel exhaustion:

```
Connection (1 TCP connection)
├── Channel 1 (for publisher 1)
├── Channel 2 (for publisher 2)
├── ...
└── Channel N (for publisher N)
```

### 4. Automatic Reconnection

The reconnect logic:

1. Monitors connection close events
2. On disconnect, waits increasing backoff (1-5 seconds)
3. Attempts connection up to 5 times
4. On success, recreates channels
5. Fires callback for application cleanup

### 5. Health Monitoring

Health checks verify:

- Connection is open
- Channel is operational
- Can declare queue passively

Fails trigger automatic reconnection.

---

## Troubleshooting

### Common Issues

#### Connection Refused

```
failed to connect to RabbitMQ: dial tcp [::1]:5672: connect: connection refused
```

**Solution:** Ensure RabbitMQ is running on the specified host and port.

#### Authentication Failed

```
ACCESS_REFUSED - Login was refused using authentication AMQPLAIN
```

**Solution:** Check username and password in configuration.

#### Channel Exhaustion

```
channel or connection already closed
```

**Solution:** Increase pool size or properly release channels.

#### Message Lost

**Solution:** 
- Use publisher confirms
- Use DLQ for failed messages
- Set appropriate TTL

### Logging

Enable logging:

```go
// Go
logger := log.New(os.Stdout, "rabbitmq: ", log.LstdFlags)
```

```rust
// Rust
RUST_LOG=debug cargo run
```

---

## Best Practices

1. **Always use connection pooling** for high-throughput scenarios
2. **Implement DLQ** for failed message handling
3. **Use health checks** in production deployments
4. **Set appropriate timeouts** for RPC calls
5. **Properly close connections** on shutdown
6. **Monitor queue depths** and consumer lag
7. **Use publisher confirms** for critical messages
8. **Configure appropriate prefetch** for consumers

---

## Performance Considerations

### Channel Pool Size

- Default: 10 channels
- For high throughput: 20-50 channels
- Too many channels: Increased memory and context switching

### Prefetch Count

- Default: 10
- For slow handlers: Lower value (1-5)
- For fast handlers: Higher value (50-100)

### Connection vs Channel

```
1 Connection + N Channels < N Connections
```

A single connection with multiple channels is more efficient than multiple connections.

---

## Security

### TLS/SSL

```go
conn, err := amqp.DialConfig(url, amqp.Config{
    TLSConfig: &tls.Config{...},
})
```

### Virtual Hosts

Use separate virtual hosts for:

- Development vs Production
- Different applications
- Tenant isolation

---

## Monitoring

### Metrics to Track

1. **Connection status** (healthy/unhealthy)
2. **Channel count** (pool utilization)
3. **Message rate** (publish/consume)
4. **Queue depth** (backlog)
5. **DLQ size** (failure rate)
6. **Latency** (end-to-end time)

---

## Conclusion

This library provides a robust, production-ready RabbitMQ client implementation in both Go and Rust. The modular design allows selective use of components while maintaining compatibility and best practices.

For more information, refer to:

- [RabbitMQ Documentation](https://www.rabbitmq.com/documentation.html)
- [AMQP 0-9-1 Reference](https://www.rabbitmq.com/amqp-0-9-1-reference.html)
- [Go AMQP Client](https://pkg.go.dev/github.com/rabbitmq/amqp091-go)
- [Rust Lapin](https://docs.rs/lapin/latest/lapin/)