package kafkabus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestBuildConsumerSaramaConfig(t *testing.T) {
	t.Parallel()

	cfg := validConsumerConfig()
	saramaCfg, err := buildConsumerSaramaConfig(cfg, nil)
	if err != nil {
		t.Fatalf("buildConsumerSaramaConfig() error = %v", err)
	}
	if saramaCfg.Consumer.Offsets.AutoCommit.Enable {
		t.Fatal("AutoCommit.Enable = true, want false")
	}
	if saramaCfg.Consumer.Offsets.Initial != sarama.OffsetOldest {
		t.Fatalf("Initial offset = %v, want OffsetOldest", saramaCfg.Consumer.Offsets.Initial)
	}
	if saramaCfg.ClientID != "kafkabus" {
		t.Fatalf("ClientID = %q, want kafkabus", saramaCfg.ClientID)
	}
	if saramaCfg.Net.DialTimeout != cfg.Net.DialTimeout ||
		saramaCfg.Net.ReadTimeout != cfg.Net.ReadTimeout ||
		saramaCfg.Net.WriteTimeout != cfg.Net.WriteTimeout ||
		saramaCfg.Net.KeepAlive != cfg.Net.KeepAlive {
		t.Fatalf("Net = %+v, want %+v", saramaCfg.Net, cfg.Net)
	}

	t.Run("latest and session timeout", func(t *testing.T) {
		t.Parallel()
		custom := cfg
		custom.AutoOffsetReset = OffsetLatest
		custom.SessionTimeout = 12 * time.Second
		got, err := buildConsumerSaramaConfig(custom, nil)
		if err != nil {
			t.Fatalf("buildConsumerSaramaConfig() error = %v", err)
		}
		if got.Consumer.Offsets.Initial != sarama.OffsetNewest {
			t.Fatalf("Initial offset = %v, want OffsetNewest", got.Consumer.Offsets.Initial)
		}
		if got.Consumer.Group.Session.Timeout != 12*time.Second {
			t.Fatalf("Session.Timeout = %v, want 12s", got.Consumer.Group.Session.Timeout)
		}
		if got.Consumer.Group.Heartbeat.Interval != 4*time.Second {
			t.Fatalf("Heartbeat.Interval = %v, want 4s", got.Consumer.Group.Heartbeat.Interval)
		}
	})

	t.Run("custom net and heartbeat override", func(t *testing.T) {
		t.Parallel()
		custom := cfg
		custom.SessionTimeout = 12 * time.Second
		custom.Net = NetConfig{
			DialTimeout:  time.Second,
			ReadTimeout:  5 * time.Second,
			WriteTimeout: 2 * time.Second,
			KeepAlive:    0,
		}
		got, err := buildConsumerSaramaConfig(custom, []func(*sarama.Config) error{
			func(sc *sarama.Config) error {
				sc.Consumer.Group.Heartbeat.Interval = 2 * time.Second
				return nil
			},
		})
		if err != nil {
			t.Fatalf("buildConsumerSaramaConfig() error = %v", err)
		}
		if got.Net.DialTimeout != time.Second || got.Net.ReadTimeout != 5*time.Second ||
			got.Net.WriteTimeout != 2*time.Second || got.Net.KeepAlive != 0 {
			t.Fatalf("Net = %+v, want custom net config", got.Net)
		}
		if got.Consumer.Group.Heartbeat.Interval != 2*time.Second {
			t.Fatalf("Heartbeat.Interval = %v, want 2s", got.Consumer.Group.Heartbeat.Interval)
		}
	})

	t.Run("auto commit cannot be enabled via custom config", func(t *testing.T) {
		t.Parallel()
		got, err := buildConsumerSaramaConfig(cfg, []func(*sarama.Config) error{
			func(sc *sarama.Config) error {
				sc.Consumer.Offsets.AutoCommit.Enable = true
				return nil
			},
		})
		if err != nil {
			t.Fatalf("buildConsumerSaramaConfig() error = %v", err)
		}
		if got.Consumer.Offsets.AutoCommit.Enable {
			t.Fatal("AutoCommit.Enable = true after custom config, want false")
		}
	})

	t.Run("custom config error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("custom error")
		_, err := buildConsumerSaramaConfig(cfg, []func(*sarama.Config) error{
			func(*sarama.Config) error { return wantErr },
		})
		if !errors.Is(err, wantErr) || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("buildConsumerSaramaConfig() error = %v, want custom and ErrInvalidConfig", err)
		}
	})

	t.Run("invalid sarama config", func(t *testing.T) {
		t.Parallel()
		_, err := buildConsumerSaramaConfig(cfg, []func(*sarama.Config) error{
			func(sc *sarama.Config) error {
				sc.Consumer.Group.Rebalance.GroupStrategies = nil
				return nil
			},
		})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("buildConsumerSaramaConfig() error = %v, want ErrInvalidConfig", err)
		}
	})
}

func TestNewConsumerValidation(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	noop := HandlerFunc(func(context.Context, []Message) error { return nil })

	t.Run("invalid config", func(t *testing.T) {
		t.Parallel()
		bad := cfg
		bad.Brokers = nil
		if _, err := NewConsumer(bad, noop); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewConsumer() error = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("nil handler", func(t *testing.T) {
		t.Parallel()
		if _, err := NewConsumer(cfg, nil); !errors.Is(err, ErrNilHandler) {
			t.Fatalf("NewConsumer(nil handler) error = %v, want ErrNilHandler", err)
		}
		if _, err := NewConsumer(cfg, HandlerFunc(nil)); !errors.Is(err, ErrNilHandler) {
			t.Fatalf("NewConsumer(nil HandlerFunc) error = %v, want ErrNilHandler", err)
		}
	})

	t.Run("option error", func(t *testing.T) {
		t.Parallel()
		optErr := errors.New("option failed")
		_, err := NewConsumer(cfg, noop, func(*options) error { return optErr })
		if !errors.Is(err, optErr) || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewConsumer() error = %v, want option error and ErrInvalidConfig", err)
		}
	})

	t.Run("sarama config error", func(t *testing.T) {
		t.Parallel()
		cfgErr := errors.New("sarama failed")
		_, err := NewConsumer(cfg, noop, WithSaramaConfig(func(*sarama.Config) error { return cfgErr }))
		if !errors.Is(err, cfgErr) || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewConsumer() error = %v, want sarama error and ErrInvalidConfig", err)
		}
	})
}

func TestConsumerLifecycle(t *testing.T) {
	t.Parallel()

	group := newFakeConsumerGroup()
	started := make(chan struct{}, 1)
	group.setConsume(func(ctx context.Context, _ []string, _ sarama.ConsumerGroupHandler) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	})
	observer := &recordingObserver{}
	consumer := newTestConsumer(t, defaultTestConsumerConfig(), HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), group, WithObserver(observer))

	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Consume was not called")
	}

	observer.mu.Lock()
	if len(observer.started) != 1 {
		t.Fatalf("StartConsumer calls = %d, want 1", len(observer.started))
	}
	startInfo := observer.started[0]
	if startInfo.GroupID != "group-1" || len(startInfo.Topics) != 1 || startInfo.Topics[0] != "topic-1" {
		t.Fatalf("StartConsumer info = %+v", startInfo)
	}
	observer.mu.Unlock()

	stopCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := consumer.Stop(stopCtx); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	if group.calls() != 1 {
		t.Fatalf("group.Close calls = %d, want 1", group.calls())
	}
	select {
	case <-group.closed:
	default:
		t.Fatal("group is not closed")
	}

	observer.mu.Lock()
	if len(observer.stopped) != 1 {
		t.Fatalf("StopConsumer calls = %d, want 1", len(observer.stopped))
	}
	stopInfo := observer.stopped[0]
	if stopInfo.GroupID != "group-1" || len(stopInfo.Topics) != 1 || stopInfo.Topics[0] != "topic-1" {
		t.Fatalf("StopConsumer info = %+v", stopInfo)
	}
	observer.mu.Unlock()

	if err := consumer.Start(t.Context()); !errors.Is(err, ErrStopped) {
		t.Fatalf("Start() after Stop error = %v, want ErrStopped", err)
	}
	if err := consumer.Stop(t.Context()); err != nil {
		t.Fatalf("second Stop() error = %v", err)
	}
	if group.calls() != 1 {
		t.Fatalf("group.Close calls after second Stop = %d, want 1", group.calls())
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.stopped) != 1 {
		t.Fatalf("StopConsumer calls after second Stop = %d, want 1", len(observer.stopped))
	}
}

func TestConsumerStartStopValidation(t *testing.T) {
	t.Parallel()

	noop := HandlerFunc(func(context.Context, []Message) error { return nil })

	t.Run("start validation", func(t *testing.T) {
		t.Parallel()
		group := newFakeConsumerGroup()
		consumer := newTestConsumer(t, defaultTestConsumerConfig(), noop, group)

		if err := consumer.Start(nil); !errors.Is(err, ErrNilContext) { //nolint:staticcheck // Проверяем обработку nil context.
			t.Fatalf("Start(nil) error = %v, want ErrNilContext", err)
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := consumer.Start(canceled); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start(canceled) error = %v, want context.Canceled", err)
		}
		if err := consumer.Start(t.Context()); err != nil {
			t.Fatalf("Start() error = %v", err)
		}
		if err := consumer.Start(t.Context()); !errors.Is(err, ErrAlreadyStarted) {
			t.Fatalf("second Start() error = %v, want ErrAlreadyStarted", err)
		}
		if err := consumer.Stop(nil); !errors.Is(err, ErrNilContext) { //nolint:staticcheck // Проверяем обработку nil context.
			t.Fatalf("Stop(nil) error = %v, want ErrNilContext", err)
		}
		if err := consumer.Stop(t.Context()); err != nil {
			t.Fatalf("Stop() error = %v", err)
		}
	})

	t.Run("stop before start", func(t *testing.T) {
		t.Parallel()
		group := newFakeConsumerGroup()
		observer := &recordingObserver{}
		consumer := newTestConsumer(t, defaultTestConsumerConfig(), noop, group, WithObserver(observer))
		if err := consumer.Stop(t.Context()); err != nil {
			t.Fatalf("Stop() error = %v", err)
		}
		if err := consumer.Start(t.Context()); !errors.Is(err, ErrStopped) {
			t.Fatalf("Start() after Stop error = %v, want ErrStopped", err)
		}
		if err := consumer.Stop(t.Context()); err != nil {
			t.Fatalf("second Stop() error = %v", err)
		}
		if group.calls() != 0 {
			t.Fatalf("group.Close calls = %d, want 0", group.calls())
		}
		observer.mu.Lock()
		defer observer.mu.Unlock()
		if len(observer.started) != 0 || len(observer.stopped) != 0 {
			t.Fatalf("observer lifecycle calls = %d/%d, want 0/0", len(observer.started), len(observer.stopped))
		}
	})
}

func TestConsumerStartErrorAllowsRetry(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	observer := &recordingObserver{}
	consumer, err := NewConsumer(cfg, HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), WithObserver(observer))
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	group := newFakeConsumerGroup()
	started := make(chan struct{}, 1)
	group.setConsume(func(ctx context.Context, _ []string, _ sarama.ConsumerGroupHandler) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	})
	dialErr := errors.New("dial failed")
	var attempts atomic.Int32
	consumer.newGroup = func() (sarama.ConsumerGroup, error) {
		if attempts.Add(1) == 1 {
			return nil, dialErr
		}
		return group, nil
	}

	if err := consumer.Start(t.Context()); !errors.Is(err, dialErr) {
		t.Fatalf("first Start() error = %v, want dial error", err)
	}
	observer.mu.Lock()
	if len(observer.started) != 0 {
		t.Fatalf("StartConsumer calls after failed Start = %d, want 0", len(observer.started))
	}
	observer.mu.Unlock()

	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("second Start() error = %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Consume was not called after retry")
	}
	if err := consumer.Stop(t.Context()); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("newGroup attempts = %d, want 2", attempts.Load())
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.started) != 1 || len(observer.stopped) != 1 {
		t.Fatalf("observer lifecycle calls = %d/%d, want 1/1", len(observer.started), len(observer.stopped))
	}
}

func TestConsumerConsumeErrorRetries(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.RetryBackoff = time.Millisecond
	cfg.MaxRetryBackoff = 2 * time.Millisecond

	consumeErr := errors.New("consume failed")
	group := newFakeConsumerGroup()
	calls := make(chan int, 4)
	var callCount atomic.Int32
	group.setConsume(func(ctx context.Context, _ []string, _ sarama.ConsumerGroupHandler) error {
		call := int(callCount.Add(1))
		calls <- call
		if call <= 2 {
			return consumeErr
		}
		<-ctx.Done()
		return ctx.Err()
	})
	observer := &recordingObserver{}
	consumer := newTestConsumer(t, cfg, HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), group, WithObserver(observer))

	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	for want := 1; want <= 3; want++ {
		select {
		case got := <-calls:
			if got != want {
				t.Fatalf("Consume call = %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("Consume call %d did not happen", want)
		}
	}
	waitFor(t, time.Second, func() bool {
		observer.mu.Lock()
		defer observer.mu.Unlock()
		return len(observer.consumerErrors) == 2
	}, "ConsumerError was not reported for both failures")

	if err := consumer.Stop(t.Context()); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.consumerErrors) != 2 {
		t.Fatalf("ConsumerError calls = %d, want 2", len(observer.consumerErrors))
	}
	for i, info := range observer.consumerErrors {
		if info.GroupID != cfg.GroupID || !errors.Is(info.Err, consumeErr) {
			t.Fatalf("ConsumerError[%d] = %+v", i, info)
		}
	}
}

func TestConsumerConsumeNilResultRetriesImmediately(t *testing.T) {
	t.Parallel()

	group := newFakeConsumerGroup()
	calls := make(chan struct{}, 4)
	var count atomic.Int32
	group.setConsume(func(ctx context.Context, _ []string, _ sarama.ConsumerGroupHandler) error {
		if count.Add(1) == 1 {
			calls <- struct{}{}
			return nil
		}
		calls <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	observer := &recordingObserver{}
	consumer := newTestConsumer(t, defaultTestConsumerConfig(), HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), group, WithObserver(observer))

	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	for call := 1; call <= 2; call++ {
		select {
		case <-calls:
		case <-time.After(time.Second):
			t.Fatalf("Consume call %d did not happen", call)
		}
	}
	if err := consumer.Stop(t.Context()); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.consumerErrors) != 0 {
		t.Fatalf("ConsumerError calls = %d, want 0", len(observer.consumerErrors))
	}
}

func TestConsumerStopCancelsRetryBackoff(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.RetryBackoff = 10 * time.Second
	cfg.MaxRetryBackoff = 10 * time.Second
	group := newFakeConsumerGroup()
	group.setConsume(func(context.Context, []string, sarama.ConsumerGroupHandler) error {
		return errors.New("consume failed")
	})
	observer := &recordingObserver{}
	consumer := newTestConsumer(t, cfg, HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), group, WithObserver(observer))

	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	waitFor(t, time.Second, func() bool {
		observer.mu.Lock()
		defer observer.mu.Unlock()
		return len(observer.consumerErrors) == 1
	}, "ConsumerError was not reported")

	stopCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := consumer.Stop(stopCtx); err != nil {
		t.Fatalf("Stop() error = %v, want nil during backoff", err)
	}
}

func TestConsumerStopTimeout(t *testing.T) {
	t.Parallel()

	group := newFakeConsumerGroup()
	closeStarted := make(chan struct{})
	closeBlock := make(chan struct{})
	group.setCloseBlock(closeStarted, closeBlock)
	observer := &recordingObserver{}
	consumer := newTestConsumer(t, defaultTestConsumerConfig(), HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), group, WithObserver(observer))

	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	shortCtx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	err := consumer.Stop(shortCtx)
	if !errors.Is(err, ErrShutdownTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop() error = %v, want ErrShutdownTimeout and DeadlineExceeded", err)
	}
	select {
	case <-closeStarted:
	case <-time.After(time.Second):
		t.Fatal("group.Close was not called")
	}

	close(closeBlock)
	stopCtx, stopCancel := context.WithTimeout(t.Context(), time.Second)
	defer stopCancel()
	if err := consumer.Stop(stopCtx); err != nil {
		t.Fatalf("Stop() after unblocking close error = %v", err)
	}
	if group.calls() != 1 {
		t.Fatalf("group.Close calls = %d, want 1", group.calls())
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.stopped) != 1 {
		t.Fatalf("StopConsumer calls = %d, want 1", len(observer.stopped))
	}
}

func TestConsumerStopDuringStart(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	observer := &recordingObserver{}
	consumer, err := NewConsumer(cfg, HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), WithObserver(observer))
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	group := newFakeConsumerGroup()
	group.setConsume(func(ctx context.Context, _ []string, _ sarama.ConsumerGroupHandler) error {
		<-ctx.Done()
		return ctx.Err()
	})
	startEntered := make(chan struct{})
	releaseStart := make(chan struct{})
	consumer.newGroup = func() (sarama.ConsumerGroup, error) {
		close(startEntered)
		<-releaseStart
		return group, nil
	}

	startDone := make(chan error, 1)
	go func() {
		startDone <- consumer.Start(t.Context())
	}()
	select {
	case <-startEntered:
	case <-time.After(time.Second):
		t.Fatal("newGroup was not called")
	}

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- consumer.Stop(t.Context())
	}()
	select {
	case err := <-stopDone:
		t.Fatalf("Stop() returned early: %v", err)
	case <-time.After(10 * time.Millisecond):
	}

	close(releaseStart)
	select {
	case err := <-startDone:
		if !errors.Is(err, ErrStopped) {
			t.Fatalf("Start() error = %v, want ErrStopped", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Start did not return")
	}
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop did not return")
	}
	if group.calls() != 1 {
		t.Fatalf("group.Close calls = %d, want 1", group.calls())
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.started) != 0 || len(observer.stopped) != 0 {
		t.Fatalf("observer lifecycle calls = %d/%d, want 0/0", len(observer.started), len(observer.stopped))
	}
}

func TestConsumerStopTimeoutDuringStart(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	consumer, err := NewConsumer(cfg, HandlerFunc(func(context.Context, []Message) error {
		return nil
	}))
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	group := newFakeConsumerGroup()
	startEntered := make(chan struct{})
	releaseStart := make(chan struct{})
	consumer.newGroup = func() (sarama.ConsumerGroup, error) {
		close(startEntered)
		<-releaseStart
		return group, nil
	}

	startDone := make(chan error, 1)
	go func() {
		startDone <- consumer.Start(t.Context())
	}()
	select {
	case <-startEntered:
	case <-time.After(time.Second):
		t.Fatal("newGroup was not called")
	}

	shortCtx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := consumer.Stop(shortCtx); !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("Stop() error = %v, want ErrShutdownTimeout", err)
	}

	close(releaseStart)
	select {
	case err := <-startDone:
		if !errors.Is(err, ErrStopped) {
			t.Fatalf("Start() error = %v, want ErrStopped", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Start did not return")
	}
	if err := consumer.Stop(t.Context()); err != nil {
		t.Fatalf("second Stop() error = %v", err)
	}
	if group.calls() != 1 {
		t.Fatalf("group.Close calls = %d, want 1", group.calls())
	}
}

func TestConsumerStartContextCancel(t *testing.T) {
	t.Parallel()

	group := newFakeConsumerGroup()
	started := make(chan struct{}, 1)
	group.setConsume(func(ctx context.Context, _ []string, _ sarama.ConsumerGroupHandler) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	})
	observer := &recordingObserver{}
	consumer := newTestConsumer(t, defaultTestConsumerConfig(), HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), group, WithObserver(observer))

	ctx, cancel := context.WithCancel(t.Context())
	if err := consumer.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Consume was not called")
	}
	cancel()
	select {
	case <-group.closed:
	case <-time.After(time.Second):
		t.Fatal("group was not closed after context cancel")
	}
	if err := consumer.Stop(t.Context()); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	if group.calls() != 1 {
		t.Fatalf("group.Close calls = %d, want 1", group.calls())
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.stopped) != 1 {
		t.Fatalf("StopConsumer calls = %d, want 1", len(observer.stopped))
	}
}

func TestConsumerConcurrentStop(t *testing.T) {
	t.Parallel()

	group := newFakeConsumerGroup()
	started := make(chan struct{}, 1)
	group.setConsume(func(ctx context.Context, _ []string, _ sarama.ConsumerGroupHandler) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	})
	observer := &recordingObserver{}
	consumer := newTestConsumer(t, defaultTestConsumerConfig(), HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), group, WithObserver(observer))
	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Consume was not called")
	}

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			errs <- consumer.Stop(ctx)
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Stop() error = %v", err)
		}
	}
	if group.calls() != 1 {
		t.Fatalf("group.Close calls = %d, want 1", group.calls())
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.stopped) != 1 {
		t.Fatalf("StopConsumer calls = %d, want 1", len(observer.stopped))
	}
}

func TestConsumerStopCloseError(t *testing.T) {
	t.Parallel()

	closeErr := errors.New("close failed")
	group := newFakeConsumerGroup()
	group.closeErr = closeErr
	consumer := newTestConsumer(t, defaultTestConsumerConfig(), HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), group)
	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := consumer.Stop(t.Context()); !errors.Is(err, closeErr) {
		t.Fatalf("Stop() error = %v, want close error", err)
	}
	if err := consumer.Stop(t.Context()); !errors.Is(err, closeErr) {
		t.Fatalf("second Stop() error = %v, want close error", err)
	}
	if group.calls() != 1 {
		t.Fatalf("group.Close calls = %d, want 1", group.calls())
	}
}

func TestNextBackoff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		current time.Duration
		max     time.Duration
		want    time.Duration
	}{
		{current: time.Millisecond, max: 30 * time.Second, want: 2 * time.Millisecond},
		{current: 2 * time.Millisecond, max: 4 * time.Millisecond, want: 4 * time.Millisecond},
		{current: 4 * time.Millisecond, max: 10 * time.Millisecond, want: 8 * time.Millisecond},
		{current: 5 * time.Millisecond, max: 10 * time.Millisecond, want: 10 * time.Millisecond},
		{current: 8 * time.Millisecond, max: 10 * time.Millisecond, want: 10 * time.Millisecond},
		{current: 10 * time.Millisecond, max: 10 * time.Millisecond, want: 10 * time.Millisecond},
		{current: 0, max: time.Second, want: 0},
	}
	for _, tt := range tests {
		if got := nextBackoff(tt.current, tt.max); got != tt.want {
			t.Fatalf("nextBackoff(%v, %v) = %v, want %v", tt.current, tt.max, got, tt.want)
		}
	}
}

func TestSleepContext(t *testing.T) {
	t.Parallel()

	if !sleepContext(t.Context(), time.Millisecond) {
		t.Fatal("sleepContext() = false, want true")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if sleepContext(canceled, time.Hour) {
		t.Fatal("sleepContext(canceled) = true, want false")
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan bool, 1)
	go func() {
		done <- sleepContext(ctx, time.Hour)
	}()
	cancel()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("sleepContext() = true after cancel, want false")
		}
	case <-time.After(time.Second):
		t.Fatal("sleepContext did not return after cancel")
	}
}
