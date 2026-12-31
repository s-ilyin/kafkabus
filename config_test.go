package kafkabus

import (
	"errors"
	"testing"
	"time"
)

func validConsumerConfig() ConsumerConfig {
	cfg := DefaultConsumerConfig()
	cfg.Brokers = []string{"broker-1:9092"}
	cfg.GroupID = "group-1"
	cfg.Topics = []string{"topic-1"}
	return cfg
}

func TestDefaultConsumerConfig(t *testing.T) {
	t.Parallel()
	cfg := DefaultConsumerConfig()
	if cfg.AutoOffsetReset != OffsetEarliest {
		t.Fatalf("AutoOffsetReset = %v, want OffsetEarliest", cfg.AutoOffsetReset)
	}
	if cfg.BatchSize != 100 {
		t.Fatalf("BatchSize = %d, want 100", cfg.BatchSize)
	}
	if cfg.BatchFlushTimeout != 100*time.Millisecond {
		t.Fatalf("BatchFlushTimeout = %v, want 100ms", cfg.BatchFlushTimeout)
	}
	if cfg.BatchProcessingTimeout != 30*time.Second {
		t.Fatalf("BatchProcessingTimeout = %v, want 30s", cfg.BatchProcessingTimeout)
	}
	if cfg.RetryBackoff != time.Second {
		t.Fatalf("RetryBackoff = %v, want 1s", cfg.RetryBackoff)
	}
	if cfg.MaxRetryBackoff != 30*time.Second {
		t.Fatalf("MaxRetryBackoff = %v, want 30s", cfg.MaxRetryBackoff)
	}
	if cfg.Net != DefaultNetConfig() {
		t.Fatalf("Net = %+v, want %+v", cfg.Net, DefaultNetConfig())
	}
}

func TestDefaultNetConfig(t *testing.T) {
	t.Parallel()
	cfg := DefaultNetConfig()
	if cfg.DialTimeout != 10*time.Second {
		t.Fatalf("DialTimeout = %v, want 10s", cfg.DialTimeout)
	}
	if cfg.ReadTimeout != 30*time.Second {
		t.Fatalf("ReadTimeout = %v, want 30s", cfg.ReadTimeout)
	}
	if cfg.WriteTimeout != 30*time.Second {
		t.Fatalf("WriteTimeout = %v, want 30s", cfg.WriteTimeout)
	}
	if cfg.KeepAlive != 60*time.Second {
		t.Fatalf("KeepAlive = %v, want 60s", cfg.KeepAlive)
	}
}

func TestConsumerConfigValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mutate  func(*ConsumerConfig)
		wantErr bool
	}{
		{name: "valid defaults"},
		{name: "latest", mutate: func(cfg *ConsumerConfig) { cfg.AutoOffsetReset = OffsetLatest }},
		{name: "no brokers", mutate: func(cfg *ConsumerConfig) { cfg.Brokers = nil }, wantErr: true},
		{name: "empty broker", mutate: func(cfg *ConsumerConfig) { cfg.Brokers = []string{" "} }, wantErr: true},
		{name: "empty group", mutate: func(cfg *ConsumerConfig) { cfg.GroupID = " " }, wantErr: true},
		{name: "no topics", mutate: func(cfg *ConsumerConfig) { cfg.Topics = nil }, wantErr: true},
		{name: "empty topic", mutate: func(cfg *ConsumerConfig) { cfg.Topics = []string{""} }, wantErr: true},
		{name: "duplicate topic", mutate: func(cfg *ConsumerConfig) { cfg.Topics = []string{"a", "a"} }, wantErr: true},
		{name: "unknown offset reset", mutate: func(cfg *ConsumerConfig) { cfg.AutoOffsetReset = 99 }, wantErr: true},
		{name: "bad batch size", mutate: func(cfg *ConsumerConfig) { cfg.BatchSize = 0 }, wantErr: true},
		{name: "bad flush timeout", mutate: func(cfg *ConsumerConfig) { cfg.BatchFlushTimeout = 0 }, wantErr: true},
		{
			name:    "negative processing timeout",
			mutate:  func(cfg *ConsumerConfig) { cfg.BatchProcessingTimeout = -time.Second },
			wantErr: true,
		},
		{
			name:    "negative session timeout",
			mutate:  func(cfg *ConsumerConfig) { cfg.SessionTimeout = -time.Second },
			wantErr: true,
		},
		{name: "zero retry backoff", mutate: func(cfg *ConsumerConfig) { cfg.RetryBackoff = 0 }, wantErr: true},
		{
			name: "max backoff less than retry",
			mutate: func(cfg *ConsumerConfig) {
				cfg.RetryBackoff = time.Second
				cfg.MaxRetryBackoff = 500 * time.Millisecond
			},
			wantErr: true,
		},
		{
			name:    "zero net dial timeout",
			mutate:  func(cfg *ConsumerConfig) { cfg.Net.DialTimeout = 0 },
			wantErr: true,
		},
		{
			name:    "zero net read timeout",
			mutate:  func(cfg *ConsumerConfig) { cfg.Net.ReadTimeout = 0 },
			wantErr: true,
		},
		{
			name:    "zero net write timeout",
			mutate:  func(cfg *ConsumerConfig) { cfg.Net.WriteTimeout = 0 },
			wantErr: true,
		},
		{
			name:    "negative net keepalive",
			mutate:  func(cfg *ConsumerConfig) { cfg.Net.KeepAlive = -time.Second },
			wantErr: true,
		},
		{
			name:   "zero net keepalive disables keepalive",
			mutate: func(cfg *ConsumerConfig) { cfg.Net.KeepAlive = 0 },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := validConsumerConfig()
			if tt.mutate != nil {
				tt.mutate(&cfg)
			}
			err := cfg.Validate()
			if tt.wantErr {
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("Validate() error = %v, want ErrInvalidConfig", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate() error = %v", err)
			}
		})
	}
}

func TestDefaultProducerConfig(t *testing.T) {
	t.Parallel()
	cfg := DefaultProducerConfig()
	if cfg.Idempotent {
		t.Fatal("Idempotent = true, want false")
	}
	if cfg.Compression != CompressionSnappy {
		t.Fatalf("Compression = %v, want CompressionSnappy", cfg.Compression)
	}
	if cfg.MaxMessageBytes != 64<<10 {
		t.Fatalf("MaxMessageBytes = %d, want %d", cfg.MaxMessageBytes, 64<<10)
	}
	if cfg.Timeout != 5*time.Second {
		t.Fatalf("Timeout = %v, want 5s", cfg.Timeout)
	}
	if cfg.Net != DefaultNetConfig() {
		t.Fatalf("Net = %+v, want %+v", cfg.Net, DefaultNetConfig())
	}
}

func TestProducerConfigValidate(t *testing.T) {
	t.Parallel()
	valid := DefaultProducerConfig()
	valid.Brokers = []string{"broker-1:9092"}

	tests := []struct {
		name    string
		mutate  func(*ProducerConfig)
		wantErr bool
	}{
		{name: "valid"},
		{name: "none compression", mutate: func(cfg *ProducerConfig) { cfg.Compression = CompressionNone }},
		{name: "no brokers", mutate: func(cfg *ProducerConfig) { cfg.Brokers = nil }, wantErr: true},
		{name: "empty broker", mutate: func(cfg *ProducerConfig) { cfg.Brokers = []string{""} }, wantErr: true},
		{name: "unknown compression", mutate: func(cfg *ProducerConfig) { cfg.Compression = 99 }, wantErr: true},
		{
			name:    "bad max message bytes",
			mutate:  func(cfg *ProducerConfig) { cfg.MaxMessageBytes = 0 },
			wantErr: true,
		},
		{name: "bad timeout", mutate: func(cfg *ProducerConfig) { cfg.Timeout = 0 }, wantErr: true},
		{
			name:    "zero net dial timeout",
			mutate:  func(cfg *ProducerConfig) { cfg.Net.DialTimeout = 0 },
			wantErr: true,
		},
		{
			name:    "zero net read timeout",
			mutate:  func(cfg *ProducerConfig) { cfg.Net.ReadTimeout = 0 },
			wantErr: true,
		},
		{
			name:    "zero net write timeout",
			mutate:  func(cfg *ProducerConfig) { cfg.Net.WriteTimeout = 0 },
			wantErr: true,
		},
		{
			name:    "negative net keepalive",
			mutate:  func(cfg *ProducerConfig) { cfg.Net.KeepAlive = -time.Second },
			wantErr: true,
		},
		{
			name:    "net read timeout not greater than producer timeout",
			mutate:  func(cfg *ProducerConfig) { cfg.Net.ReadTimeout = cfg.Timeout },
			wantErr: true,
		},
		{
			name:   "zero net keepalive disables keepalive",
			mutate: func(cfg *ProducerConfig) { cfg.Net.KeepAlive = 0 },
		},
		{
			name: "custom net values",
			mutate: func(cfg *ProducerConfig) {
				cfg.Net = NetConfig{
					DialTimeout:  time.Second,
					ReadTimeout:  20 * time.Second,
					WriteTimeout: 3 * time.Second,
					KeepAlive:    15 * time.Second,
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := valid
			if tt.mutate != nil {
				tt.mutate(&cfg)
			}
			err := cfg.Validate()
			if tt.wantErr {
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("Validate() error = %v, want ErrInvalidConfig", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate() error = %v", err)
			}
		})
	}
}

func TestConfigClone(t *testing.T) {
	t.Parallel()
	consumer := validConsumerConfig()
	clonedConsumer := consumer.clone()
	consumer.Brokers[0] = "changed"
	consumer.Topics[0] = "changed"
	if clonedConsumer.Brokers[0] != "broker-1:9092" {
		t.Fatalf("consumer brokers cloned incorrectly: %q", clonedConsumer.Brokers[0])
	}
	if clonedConsumer.Topics[0] != "topic-1" {
		t.Fatalf("consumer topics cloned incorrectly: %q", clonedConsumer.Topics[0])
	}

	producer := DefaultProducerConfig()
	producer.Brokers = []string{"broker-1:9092"}
	clonedProducer := producer.clone()
	producer.Brokers[0] = "changed"
	if clonedProducer.Brokers[0] != "broker-1:9092" {
		t.Fatalf("producer brokers cloned incorrectly: %q", clonedProducer.Brokers[0])
	}
}
