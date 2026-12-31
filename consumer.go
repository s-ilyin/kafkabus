package kafkabus

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

type consumerState uint8

const (
	stateNew consumerState = iota
	stateStarting
	stateRunning
	stateStopping
	stateStopped
)

// Consumer читает Kafka-топики батчами и коммитит offset'ы только после
// успешной обработки батча.
type Consumer struct {
	cfg      ConsumerConfig
	handler  Handler
	observer *observerRuntime
	newGroup func() (sarama.ConsumerGroup, error)

	mu       sync.Mutex
	state    consumerState
	group    sarama.ConsumerGroup
	cancel   context.CancelFunc
	done     chan struct{}
	closeErr error
}

// NewConsumer создаёт consumer. Соединение с Kafka устанавливается при Start,
// поэтому ошибки подключения возвращаются из Start.
//
//nolint:gocritic // Конфигурация передаётся по значению для удобства публичного API.
func NewConsumer(cfg ConsumerConfig, handler Handler, opts ...Option) (*Consumer, error) {
	cfg = cfg.clone()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if handler == nil {
		return nil, ErrNilHandler
	}
	if fn, ok := handler.(HandlerFunc); ok && fn == nil {
		return nil, ErrNilHandler
	}
	parsedOpts, err := applyOptions(opts)
	if err != nil {
		return nil, fmt.Errorf("%w: apply options: %w", ErrInvalidConfig, err)
	}
	saramaCfg, err := buildConsumerSaramaConfig(cfg, parsedOpts.saramaConfig)
	if err != nil {
		return nil, err
	}
	return &Consumer{
		cfg:      cfg,
		handler:  handler,
		observer: newObserverRuntime(parsedOpts.observer, parsedOpts.observerPanicHandler),
		newGroup: func() (sarama.ConsumerGroup, error) {
			group, err := sarama.NewConsumerGroup(cfg.Brokers, cfg.GroupID, saramaCfg)
			if err != nil {
				return nil, fmt.Errorf("create consumer group: %w", err)
			}
			return group, nil
		},
		done: make(chan struct{}),
	}, nil
}

//nolint:gocritic // Конфигурация передаётся по значению для единообразия с NewConsumer.
func buildConsumerSaramaConfig(
	cfg ConsumerConfig,
	configure []func(*sarama.Config) error,
) (*sarama.Config, error) {
	saramaCfg := sarama.NewConfig()
	saramaCfg.ClientID = "kafkabus"
	// Коммит делаем явно после успешной обработки батча.
	saramaCfg.Consumer.Offsets.AutoCommit.Enable = false
	if cfg.AutoOffsetReset == OffsetLatest {
		saramaCfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	} else {
		saramaCfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	}
	if cfg.SessionTimeout > 0 {
		saramaCfg.Consumer.Group.Session.Timeout = cfg.SessionTimeout
		saramaCfg.Consumer.Group.Heartbeat.Interval = cfg.SessionTimeout / 3
	}
	saramaCfg.Net.KeepAlive = cfg.Net.KeepAlive
	saramaCfg.Net.DialTimeout = cfg.Net.DialTimeout
	saramaCfg.Net.ReadTimeout = cfg.Net.ReadTimeout
	saramaCfg.Net.WriteTimeout = cfg.Net.WriteTimeout
	for _, fn := range configure {
		if err := fn(saramaCfg); err != nil {
			return nil, fmt.Errorf("%w: configure sarama: %w", ErrInvalidConfig, err)
		}
	}
	// Явный коммит — инвариант библиотеки: offset'ы нельзя коммитить до
	// успешной обработки батча, даже если WithSaramaConfig включил auto commit.
	saramaCfg.Consumer.Offsets.AutoCommit.Enable = false
	if err := saramaCfg.Validate(); err != nil {
		return nil, fmt.Errorf("%w: sarama config: %w", ErrInvalidConfig, err)
	}
	return saramaCfg, nil
}

// Start запускает consumer group в фоновой горутине.
//
// После Stop consumer нельзя перезапустить. Отмена ctx останавливает consumer
// так же, как Stop, и закрывает consumer group.
func (c *Consumer) Start(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("kafkabus: start consumer: %w", err)
	}

	c.mu.Lock()
	switch c.state {
	case stateNew:
		c.state = stateStarting
	case stateStarting, stateRunning, stateStopping:
		c.mu.Unlock()
		return ErrAlreadyStarted
	case stateStopped:
		c.mu.Unlock()
		return ErrStopped
	}
	c.mu.Unlock()

	// Создание consumer group может блокироваться на сети, поэтому не
	// держим mutex: Stop в это время переводит consumer в stateStopping
	// и ждёт завершения запуска.
	group, err := c.newGroup()
	if err != nil {
		c.mu.Lock()
		if c.state == stateStarting {
			// Разрешаем повторный Start после ошибки подключения.
			c.state = stateNew
			c.mu.Unlock()
			return err
		}
		c.state = stateStopped
		close(c.done)
		c.mu.Unlock()
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	c.mu.Lock()
	if c.state != stateStarting {
		// Stop был вызван во время подключения.
		c.mu.Unlock()
		cancel()
		closeErr := group.Close()
		c.mu.Lock()
		if closeErr != nil {
			c.closeErr = fmt.Errorf("close consumer group: %w", closeErr)
		}
		c.state = stateStopped
		close(c.done)
		c.mu.Unlock()
		return ErrStopped
	}
	c.group = group
	c.cancel = cancel
	c.state = stateRunning
	c.mu.Unlock()

	c.observer.startConsumer(ctx, ConsumerInfo{
		GroupID: c.cfg.GroupID,
		Topics:  append([]string(nil), c.cfg.Topics...),
	})
	go c.run(runCtx)
	return nil
}

// Stop останавливает consumer и ждёт закрытия consumer group до дедлайна ctx.
// Stop идемпотентен и безопасен при конкурентных вызовах. Если дедлайн
// истёк, возвращается ErrShutdownTimeout, а остановка продолжается в фоне.
func (c *Consumer) Stop(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}

	c.mu.Lock()
	switch c.state {
	case stateNew:
		c.state = stateStopped
		close(c.done)
		c.mu.Unlock()
		return nil
	case stateStopped:
		err := c.closeErr
		c.mu.Unlock()
		return err
	case stateStarting:
		c.state = stateStopping
	case stateRunning:
		c.state = stateStopping
		if c.cancel != nil {
			c.cancel()
		}
	case stateStopping:
	}
	done := c.done
	c.mu.Unlock()

	select {
	case <-done:
		c.mu.Lock()
		err := c.closeErr
		c.mu.Unlock()
		return err
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, ctx.Err())
	}
}

func (c *Consumer) run(ctx context.Context) {
	defer func() {
		closeErr := c.group.Close()
		c.observer.stopConsumer(context.WithoutCancel(ctx), ConsumerInfo{
			GroupID: c.cfg.GroupID,
			Topics:  append([]string(nil), c.cfg.Topics...),
		})
		c.mu.Lock()
		if closeErr != nil {
			c.closeErr = fmt.Errorf("close consumer group: %w", closeErr)
		}
		c.cancel = nil
		c.state = stateStopped
		c.mu.Unlock()
		close(c.done)
	}()

	handler := &groupHandler{
		cfg:      c.cfg,
		handler:  c.handler,
		observer: c.observer,
	}
	backoff := c.cfg.RetryBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		err := c.group.Consume(ctx, c.cfg.Topics, handler)
		if err == nil {
			backoff = c.cfg.RetryBackoff
			continue
		}
		if ctx.Err() != nil || errors.Is(err, sarama.ErrClosedConsumerGroup) {
			return
		}
		c.observer.consumerError(ctx, ErrorInfo{GroupID: c.cfg.GroupID, Err: err})
		if !sleepContext(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff, c.cfg.MaxRetryBackoff)
	}
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextBackoff(current, maxBackoff time.Duration) time.Duration {
	if current >= maxBackoff {
		return maxBackoff
	}
	if current > maxBackoff/2 {
		return maxBackoff
	}
	next := current * 2
	if next > maxBackoff {
		return maxBackoff
	}
	return next
}
