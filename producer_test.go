package kafkabus

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func newTestProducer(t *testing.T, producer syncProducer, opts ...Option) *Producer {
	t.Helper()
	parsedOpts, err := applyOptions(opts)
	if err != nil {
		t.Fatalf("applyOptions() error = %v", err)
	}
	return newProducerWith(producer, parsedOpts)
}

func TestBuildProducerSaramaConfig(t *testing.T) {
	t.Parallel()

	cfg := DefaultProducerConfig()
	cfg.Brokers = []string{"broker:9092"}
	saramaCfg, err := buildProducerSaramaConfig(cfg, nil)
	if err != nil {
		t.Fatalf("buildProducerSaramaConfig() error = %v", err)
	}
	if saramaCfg.Producer.Idempotent {
		t.Fatal("Producer.Idempotent = true, want false")
	}
	if saramaCfg.Producer.RequiredAcks != sarama.WaitForAll {
		t.Fatalf("RequiredAcks = %v, want WaitForAll", saramaCfg.Producer.RequiredAcks)
	}
	if saramaCfg.Producer.Retry.Max <= 0 {
		t.Fatalf("Producer.Retry.Max = %d, want > 0", saramaCfg.Producer.Retry.Max)
	}
	if !saramaCfg.Producer.Return.Successes {
		t.Fatal("Producer.Return.Successes = false, want true")
	}
	if saramaCfg.Producer.Compression != sarama.CompressionSnappy {
		t.Fatalf("Compression = %v, want snappy", saramaCfg.Producer.Compression)
	}
	if saramaCfg.Net.DialTimeout != cfg.Net.DialTimeout ||
		saramaCfg.Net.ReadTimeout != cfg.Net.ReadTimeout ||
		saramaCfg.Net.WriteTimeout != cfg.Net.WriteTimeout ||
		saramaCfg.Net.KeepAlive != cfg.Net.KeepAlive {
		t.Fatalf("Net = %+v, want %+v", saramaCfg.Net, cfg.Net)
	}

	t.Run("custom config applied", func(t *testing.T) {
		t.Parallel()
		custom := func(sc *sarama.Config) error {
			sc.Producer.Compression = sarama.CompressionNone
			sc.Net.MaxOpenRequests = 5
			return nil
		}
		got, err := buildProducerSaramaConfig(cfg, []func(*sarama.Config) error{custom})
		if err != nil {
			t.Fatalf("buildProducerSaramaConfig() error = %v", err)
		}
		if got.Producer.Compression != sarama.CompressionNone {
			t.Fatalf("Compression = %v, want none", got.Producer.Compression)
		}
		// При выключенной идемпотентности MaxOpenRequests можно менять.
		if got.Net.MaxOpenRequests != 5 {
			t.Fatalf("MaxOpenRequests = %d, want 5", got.Net.MaxOpenRequests)
		}
	})

	t.Run("wait for all cannot be disabled", func(t *testing.T) {
		t.Parallel()
		got, err := buildProducerSaramaConfig(cfg, []func(*sarama.Config) error{
			func(sc *sarama.Config) error {
				sc.Producer.RequiredAcks = sarama.NoResponse
				return nil
			},
		})
		if err != nil {
			t.Fatalf("buildProducerSaramaConfig() error = %v", err)
		}
		if got.Producer.RequiredAcks != sarama.WaitForAll {
			t.Fatalf("RequiredAcks = %v, want WaitForAll", got.Producer.RequiredAcks)
		}
	})

	t.Run("idempotent enabled", func(t *testing.T) {
		t.Parallel()
		idempotentCfg := cfg
		idempotentCfg.Idempotent = true
		got, err := buildProducerSaramaConfig(idempotentCfg, []func(*sarama.Config) error{
			func(sc *sarama.Config) error {
				sc.Net.MaxOpenRequests = 5
				return nil
			},
		})
		if err != nil {
			t.Fatalf("buildProducerSaramaConfig() error = %v", err)
		}
		if !got.Producer.Idempotent {
			t.Fatal("Producer.Idempotent = false, want true")
		}
		if got.Producer.RequiredAcks != sarama.WaitForAll {
			t.Fatalf("RequiredAcks = %v, want WaitForAll", got.Producer.RequiredAcks)
		}
		if got.Net.MaxOpenRequests != 1 {
			t.Fatalf("MaxOpenRequests = %d, want 1", got.Net.MaxOpenRequests)
		}
	})

	t.Run("custom config error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("custom error")
		_, err := buildProducerSaramaConfig(cfg, []func(*sarama.Config) error{
			func(*sarama.Config) error { return wantErr },
		})
		if !errors.Is(err, wantErr) || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("buildProducerSaramaConfig() error = %v, want custom error and ErrInvalidConfig", err)
		}
	})

	t.Run("invalid sarama config", func(t *testing.T) {
		t.Parallel()
		_, err := buildProducerSaramaConfig(cfg, []func(*sarama.Config) error{
			func(sc *sarama.Config) error {
				sc.Producer.Partitioner = nil
				return nil
			},
		})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("buildProducerSaramaConfig() error = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("net settings can be overridden", func(t *testing.T) {
		t.Parallel()
		custom := func(sc *sarama.Config) error {
			sc.Net.DialTimeout = 2 * time.Second
			sc.Net.ReadTimeout = 20 * time.Second
			sc.Net.WriteTimeout = 4 * time.Second
			sc.Net.KeepAlive = 0
			return nil
		}
		got, err := buildProducerSaramaConfig(cfg, []func(*sarama.Config) error{custom})
		if err != nil {
			t.Fatalf("buildProducerSaramaConfig() error = %v", err)
		}
		if got.Net.DialTimeout != 2*time.Second || got.Net.ReadTimeout != 20*time.Second ||
			got.Net.WriteTimeout != 4*time.Second || got.Net.KeepAlive != 0 {
			t.Fatalf("Net = %+v, want custom net config", got.Net)
		}
	})

	t.Run("read timeout must exceed producer timeout", func(t *testing.T) {
		t.Parallel()
		_, err := buildProducerSaramaConfig(cfg, []func(*sarama.Config) error{
			func(sc *sarama.Config) error {
				sc.Net.ReadTimeout = sc.Producer.Timeout
				return nil
			},
		})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("buildProducerSaramaConfig() error = %v, want ErrInvalidConfig", err)
		}
	})
}

func TestCompressionCodecMapping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   Compression
		want sarama.CompressionCodec
	}{
		{name: "none", in: CompressionNone, want: sarama.CompressionNone},
		{name: "gzip", in: CompressionGZIP, want: sarama.CompressionGZIP},
		{name: "snappy", in: CompressionSnappy, want: sarama.CompressionSnappy},
		{name: "lz4", in: CompressionLZ4, want: sarama.CompressionLZ4},
		{name: "zstd", in: CompressionZSTD, want: sarama.CompressionZSTD},
		{name: "unknown", in: Compression(255), want: sarama.CompressionNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := compressionCodec(tt.in); got != tt.want {
				t.Fatalf("compressionCodec(%d) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

func TestNewProducerValidation(t *testing.T) {
	t.Parallel()
	cfg := DefaultProducerConfig()
	if _, err := NewProducer(cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewProducer() error = %v, want ErrInvalidConfig", err)
	}
}

func TestNewProducerErrors(t *testing.T) {
	t.Parallel()

	valid := DefaultProducerConfig()
	valid.Brokers = []string{"broker:9092"}

	t.Run("option error", func(t *testing.T) {
		t.Parallel()
		optErr := errors.New("option failed")
		_, err := NewProducer(valid, func(*options) error { return optErr })
		if !errors.Is(err, optErr) || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewProducer() error = %v, want option error and ErrInvalidConfig", err)
		}
	})

	t.Run("sarama config error", func(t *testing.T) {
		t.Parallel()
		cfgErr := errors.New("sarama failed")
		_, err := NewProducer(valid, WithSaramaConfig(func(*sarama.Config) error { return cfgErr }))
		if !errors.Is(err, cfgErr) || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewProducer() error = %v, want sarama error and ErrInvalidConfig", err)
		}
	})

	t.Run("broker unavailable", func(t *testing.T) {
		t.Parallel()
		cfg := DefaultProducerConfig()
		cfg.Brokers = []string{"127.0.0.1:1"}
		cfg.Timeout = 50 * time.Millisecond
		cfg.Net = NetConfig{
			DialTimeout:  50 * time.Millisecond,
			ReadTimeout:  200 * time.Millisecond,
			WriteTimeout: 200 * time.Millisecond,
			KeepAlive:    time.Second,
		}
		if _, err := NewProducer(cfg); err == nil {
			t.Fatal("NewProducer() error = nil, want connection error")
		}
	})
}

func TestProducerProduceBatchValidation(t *testing.T) {
	t.Parallel()
	fake := &fakeSyncProducer{}
	producer := newTestProducer(t, fake)

	if _, err := producer.ProduceBatch(nil, []Message{{Topic: "topic"}}); !errors.Is(err, ErrNilContext) { //nolint:staticcheck // Проверяем обработку nil context.
		t.Fatalf("ProduceBatch(nil ctx) error = %v, want ErrNilContext", err)
	}
	results, err := producer.ProduceBatch(t.Context(), nil)
	if err != nil || results != nil {
		t.Fatalf("ProduceBatch(empty) = %v, %v; want nil, nil", results, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := producer.ProduceBatch(ctx, []Message{{Topic: "topic"}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ProduceBatch(canceled ctx) error = %v, want context.Canceled", err)
	}
	if _, err := producer.ProduceBatch(t.Context(), []Message{{Topic: " "}}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("ProduceBatch(invalid message) error = %v, want ErrInvalidMessage", err)
	}
	if batches := fake.sentBatches(); len(batches) != 0 {
		t.Fatalf("SendMessages called %d times, want 0", len(batches))
	}
}

func TestProducerProduceBatchSuccess(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	fake := &fakeSyncProducer{
		send: func(messages []*sarama.ProducerMessage) error {
			messages[0].Partition = 3
			messages[0].Offset = 10
			messages[1].Partition = 4
			messages[1].Offset = 20
			return nil
		},
	}
	observer := &recordingObserver{}
	producer := newTestProducer(t, fake, WithObserver(observer))
	messages := []Message{
		{
			Topic: "topic-1",
			Key:   []byte("key-1"),
			Value: []byte("value-1"),
			Headers: []Header{
				{Key: "duplicate", Value: []byte("first")},
				{Key: "other", Value: []byte("value")},
				{Key: "duplicate", Value: []byte("second")},
			},
			Timestamp: now,
		},
		{Topic: "topic-2", Key: []byte("key-2"), Value: []byte("value-2")},
	}

	results, err := producer.ProduceBatch(t.Context(), messages)
	if err != nil {
		t.Fatalf("ProduceBatch() error = %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("len(results) = %d, want 2", len(results))
	}
	if results[0].Topic != "topic-1" || results[0].Partition != 3 || results[0].Offset != 10 || results[0].Error != nil {
		t.Fatalf("results[0] = %+v", results[0])
	}
	if results[1].Topic != "topic-2" || results[1].Partition != 4 || results[1].Offset != 20 || results[1].Error != nil {
		t.Fatalf("results[1] = %+v", results[1])
	}

	batches := fake.sentBatches()
	if len(batches) != 1 || len(batches[0]) != 2 {
		t.Fatalf("sent batches = %+v", batches)
	}
	sent := batches[0][0]
	if sent.Topic != "topic-1" {
		t.Fatalf("sent topic = %q, want topic-1", sent.Topic)
	}
	key, err := sent.Key.Encode()
	if err != nil {
		t.Fatalf("key Encode() error = %v", err)
	}
	if string(key) != "key-1" {
		t.Fatalf("key = %q, want key-1", key)
	}
	value, err := sent.Value.Encode()
	if err != nil {
		t.Fatalf("value Encode() error = %v", err)
	}
	if string(value) != "value-1" {
		t.Fatalf("value = %q, want value-1", value)
	}
	if len(sent.Headers) != 3 {
		t.Fatalf("len(headers) = %d, want 3", len(sent.Headers))
	}
	if string(sent.Headers[0].Key) != "duplicate" || string(sent.Headers[0].Value) != "first" {
		t.Fatalf("headers[0] = %q=%q", sent.Headers[0].Key, sent.Headers[0].Value)
	}
	if string(sent.Headers[2].Key) != "duplicate" || string(sent.Headers[2].Value) != "second" {
		t.Fatalf("headers[2] = %q=%q", sent.Headers[2].Key, sent.Headers[2].Value)
	}
	if !sent.Timestamp.Equal(now) {
		t.Fatalf("timestamp = %v, want %v", sent.Timestamp, now)
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.produces) != 1 || observer.produces[0].Count != 2 {
		t.Fatalf("StartProduce calls = %+v", observer.produces)
	}
	if len(observer.produceResults) != 1 {
		t.Fatalf("StartProduce finish calls = %+v", observer.produceResults)
	}
	outcome := observer.produceResults[0]
	if outcome.Count != 2 || outcome.Failed != 0 || outcome.Err != nil {
		t.Fatalf("produce outcome = %+v", outcome)
	}
}

func TestProducerProduceBatchFullError(t *testing.T) {
	t.Parallel()
	sendErr := errors.New("send failed")
	fake := &fakeSyncProducer{
		send: func([]*sarama.ProducerMessage) error { return sendErr },
	}
	observer := &recordingObserver{}
	producer := newTestProducer(t, fake, WithObserver(observer))

	results, err := producer.ProduceBatch(t.Context(), []Message{
		{Topic: "topic-1"},
		{Topic: "topic-2"},
	})
	if !errors.Is(err, sendErr) {
		t.Fatalf("ProduceBatch() error = %v, want send error", err)
	}
	if len(results) != 2 {
		t.Fatalf("len(results) = %d, want 2", len(results))
	}
	for i, result := range results {
		if !errors.Is(result.Error, sendErr) {
			t.Fatalf("results[%d].Error = %v, want send error", i, result.Error)
		}
	}
	if results[0].Topic != "topic-1" || results[1].Topic != "topic-2" {
		t.Fatalf("topics = %q, %q", results[0].Topic, results[1].Topic)
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.produceResults) != 1 {
		t.Fatalf("produce finish calls = %d, want 1", len(observer.produceResults))
	}
	outcome := observer.produceResults[0]
	if outcome.Failed != 2 || !errors.Is(outcome.Err, sendErr) {
		t.Fatalf("produce outcome = %+v", outcome)
	}
}

func TestProducerProduceBatchPartialErrorMapping(t *testing.T) {
	t.Parallel()
	partialErr := errors.New("partition unavailable")
	fake := &fakeSyncProducer{
		send: func(messages []*sarama.ProducerMessage) error {
			messages[0].Partition = 1
			messages[0].Offset = 100
			messages[1].Partition = 2
			messages[1].Offset = 200
			messages[2].Partition = 3
			messages[2].Offset = 300
			return sarama.ProducerErrors{
				{Msg: messages[1], Err: partialErr},
			}
		},
	}
	producer := newTestProducer(t, fake)

	results, err := producer.ProduceBatch(t.Context(), []Message{
		{Topic: "topic-1"},
		{Topic: "topic-2"},
		{Topic: "topic-3"},
	})
	if !errors.Is(err, partialErr) {
		t.Fatalf("ProduceBatch() error = %v, want partial error", err)
	}
	if !strings.Contains(err.Error(), "message 1") {
		t.Fatalf("ProduceBatch() error = %v, want message index", err)
	}
	if results[0].Error != nil || results[0].Partition != 1 || results[0].Offset != 100 {
		t.Fatalf("results[0] = %+v, want success", results[0])
	}
	if !errors.Is(results[1].Error, partialErr) || results[1].Topic != "topic-2" {
		t.Fatalf("results[1] = %+v, want failed topic-2", results[1])
	}
	if results[2].Error != nil || results[2].Partition != 3 || results[2].Offset != 300 {
		t.Fatalf("results[2] = %+v, want success", results[2])
	}
}

func TestProducerProduceBatchProducerErrorsOrderIndependent(t *testing.T) {
	t.Parallel()
	errFirst := errors.New("first")
	errSecond := errors.New("second")
	fake := &fakeSyncProducer{
		send: func(messages []*sarama.ProducerMessage) error {
			return sarama.ProducerErrors{
				{Msg: messages[1], Err: errSecond},
				{Msg: messages[0], Err: errFirst},
			}
		},
	}
	producer := newTestProducer(t, fake)

	results, err := producer.ProduceBatch(t.Context(), []Message{
		{Topic: "topic-1"},
		{Topic: "topic-2"},
	})
	if !errors.Is(err, errFirst) || !errors.Is(err, errSecond) {
		t.Fatalf("ProduceBatch() error = %v, want both errors", err)
	}
	if !errors.Is(results[0].Error, errFirst) {
		t.Fatalf("results[0].Error = %v, want errFirst", results[0].Error)
	}
	if !errors.Is(results[1].Error, errSecond) {
		t.Fatalf("results[1].Error = %v, want errSecond", results[1].Error)
	}
}

func TestProducerProduceBatchProducerErrorsEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("empty producer errors fall back", func(t *testing.T) {
		t.Parallel()
		fake := &fakeSyncProducer{
			send: func([]*sarama.ProducerMessage) error { return sarama.ProducerErrors{} },
		}
		producer := newTestProducer(t, fake)

		results, err := producer.ProduceBatch(t.Context(), []Message{{Topic: "topic-1"}})
		if err == nil || !strings.Contains(err.Error(), "Failed to deliver") {
			t.Fatalf("ProduceBatch() error = %v, want wrapped ProducerErrors", err)
		}
		if len(results) != 1 || results[0].Error == nil {
			t.Fatalf("results = %+v, want failed result", results)
		}
	})

	t.Run("nil and empty entries are skipped", func(t *testing.T) {
		t.Parallel()
		fake := &fakeSyncProducer{
			send: func(messages []*sarama.ProducerMessage) error {
				return sarama.ProducerErrors{
					nil,
					{Msg: messages[0]},
				}
			},
		}
		producer := newTestProducer(t, fake)

		results, err := producer.ProduceBatch(t.Context(), []Message{{Topic: "topic-1"}})
		if err == nil || !strings.Contains(err.Error(), "Failed to deliver") {
			t.Fatalf("ProduceBatch() error = %v, want wrapped ProducerErrors", err)
		}
		if len(results) != 1 || results[0].Error == nil {
			t.Fatalf("results = %+v, want failed result", results)
		}
	})

	t.Run("unknown message falls back to batch error", func(t *testing.T) {
		t.Parallel()
		orphanErr := errors.New("orphan")
		fake := &fakeSyncProducer{
			send: func([]*sarama.ProducerMessage) error {
				return sarama.ProducerErrors{
					{Msg: &sarama.ProducerMessage{Topic: "unknown"}, Err: orphanErr},
				}
			},
		}
		producer := newTestProducer(t, fake)

		results, err := producer.ProduceBatch(t.Context(), []Message{{Topic: "topic-1"}})
		if err == nil || !strings.Contains(err.Error(), "Failed to deliver") {
			t.Fatalf("ProduceBatch() error = %v, want wrapped ProducerErrors", err)
		}
		if len(results) != 1 || results[0].Error == nil {
			t.Fatalf("results = %+v, want failed result", results)
		}
	})

	t.Run("nil entries do not prevent mapped errors", func(t *testing.T) {
		t.Parallel()
		knownErr := errors.New("known")
		fake := &fakeSyncProducer{
			send: func(messages []*sarama.ProducerMessage) error {
				return sarama.ProducerErrors{
					nil,
					{Msg: messages[0]},
					{Msg: messages[1], Err: knownErr},
				}
			},
		}
		producer := newTestProducer(t, fake)

		results, err := producer.ProduceBatch(t.Context(), []Message{
			{Topic: "topic-1"},
			{Topic: "topic-2"},
		})
		if !errors.Is(err, knownErr) {
			t.Fatalf("ProduceBatch() error = %v, want known error", err)
		}
		if results[0].Error != nil {
			t.Fatalf("results[0].Error = %v, want nil", results[0].Error)
		}
		if !errors.Is(results[1].Error, knownErr) {
			t.Fatalf("results[1].Error = %v, want known error", results[1].Error)
		}
	})

	t.Run("mixed mapped and unknown errors", func(t *testing.T) {
		t.Parallel()
		knownErr := errors.New("known")
		unknownErr := errors.New("unknown")
		fake := &fakeSyncProducer{
			send: func(messages []*sarama.ProducerMessage) error {
				return sarama.ProducerErrors{
					{Msg: messages[0], Err: knownErr},
					{Msg: &sarama.ProducerMessage{Topic: "unknown"}, Err: unknownErr},
				}
			},
		}
		producer := newTestProducer(t, fake)

		results, err := producer.ProduceBatch(t.Context(), []Message{
			{Topic: "topic-1"},
			{Topic: "topic-2"},
		})
		if !errors.Is(err, knownErr) || !errors.Is(err, unknownErr) {
			t.Fatalf("ProduceBatch() error = %v, want known and unknown errors", err)
		}
		if !errors.Is(results[0].Error, knownErr) {
			t.Fatalf("results[0].Error = %v, want known error", results[0].Error)
		}
	})
}

func TestProducerWorksWithPanickingObserver(t *testing.T) {
	t.Parallel()

	fake := &fakeSyncProducer{}
	recorder := &panicRecorder{}
	producer := newTestProducer(t, fake,
		WithObserver(panicObserver{}),
		WithObserverPanicHandler(recorder.handle),
	)
	results, err := producer.ProduceBatch(t.Context(), []Message{{Topic: "topic-1"}})
	if err != nil {
		t.Fatalf("ProduceBatch() error = %v", err)
	}
	if len(results) != 1 || results[0].Topic != "topic-1" {
		t.Fatalf("ProduceBatch() results = %+v", results)
	}
	methods, panics := recorder.snapshot()
	if len(methods) != 1 || methods[0] != "StartProduce" {
		t.Fatalf("observer panic methods = %v, want [StartProduce]", methods)
	}
	if panics[0] == nil || len(panics[0].Stack) == 0 {
		t.Fatalf("observer panic = %+v, want stack", panics[0])
	}
}

func TestProducerClose(t *testing.T) {
	t.Parallel()
	closeErr := errors.New("close failed")
	fake := &fakeSyncProducer{closeErr: closeErr}
	producer := newTestProducer(t, fake)

	if err := producer.Close(); !errors.Is(err, closeErr) {
		t.Fatalf("Close() error = %v, want close error", err)
	}
	if err := producer.Close(); !errors.Is(err, closeErr) {
		t.Fatalf("second Close() error = %v, want close error", err)
	}
	if fake.closeCount() != 1 {
		t.Fatalf("Close called %d times, want 1", fake.closeCount())
	}
	if _, err := producer.ProduceBatch(t.Context(), []Message{{Topic: "topic"}}); !errors.Is(err, ErrClosed) {
		t.Fatalf("ProduceBatch() after Close error = %v, want ErrClosed", err)
	}
	if batches := fake.sentBatches(); len(batches) != 0 {
		t.Fatalf("SendMessages called %d times after Close, want 0", len(batches))
	}
}
