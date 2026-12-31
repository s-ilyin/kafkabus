package kafkabus

import (
	"fmt"
	"strings"
	"time"
)

// OffsetReset задаёт начальный offset для consumer group, если для группы
// ещё нет сохранённого offset.
type OffsetReset uint8

const (
	// OffsetEarliest начинает чтение с самого раннего доступного сообщения.
	OffsetEarliest OffsetReset = iota
	// OffsetLatest начинает чтение с самых новых сообщений.
	OffsetLatest
)

// Compression задаёт кодек сжатия producer.
type Compression uint8

const (
	// CompressionNone отключает сжатие.
	CompressionNone Compression = iota
	// CompressionGZIP включает gzip.
	CompressionGZIP
	// CompressionSnappy включает snappy.
	CompressionSnappy
	// CompressionLZ4 включает lz4.
	CompressionLZ4
	// CompressionZSTD включает zstd.
	CompressionZSTD
)

const (
	defaultDialTimeout  = 10 * time.Second
	defaultReadTimeout  = 30 * time.Second
	defaultWriteTimeout = 30 * time.Second
	defaultKeepAlive    = 60 * time.Second
)

// NetConfig настраивает сетевое соединение с брокерами Kafka.
type NetConfig struct {
	// DialTimeout — таймаут установки соединения с брокером.
	DialTimeout time.Duration
	// ReadTimeout — таймаут чтения ответа брокера.
	ReadTimeout time.Duration
	// WriteTimeout — таймаут записи запроса брокеру.
	WriteTimeout time.Duration
	// KeepAlive — период TCP keepalive. Ноль отключает keepalive.
	KeepAlive time.Duration
}

// DefaultNetConfig возвращает сетевые настройки с разумными значениями по
// умолчанию: DialTimeout=10s, ReadTimeout=30s, WriteTimeout=30s,
// KeepAlive=60s.
func DefaultNetConfig() NetConfig {
	return NetConfig{
		DialTimeout:  defaultDialTimeout,
		ReadTimeout:  defaultReadTimeout,
		WriteTimeout: defaultWriteTimeout,
		KeepAlive:    defaultKeepAlive,
	}
}

// ConsumerConfig настраивает consumer group.
type ConsumerConfig struct {
	// Brokers — адреса брокеров Kafka.
	Brokers []string
	// GroupID — имя consumer group.
	GroupID string
	// Topics — топики, которые читает consumer.
	Topics []string
	// AutoOffsetReset задаёт начальный offset при отсутствии сохранённого.
	AutoOffsetReset OffsetReset
	// BatchSize — максимальное число сообщений в батче.
	BatchSize int
	// BatchFlushTimeout — максимальное время накопления батча.
	BatchFlushTimeout time.Duration
	// BatchProcessingTimeout ограничивает обработку одного батча.
	// Ноль отключает дополнительный таймаут; контекст сессии всё равно
	// отменяется при ребалансе и остановке.
	BatchProcessingTimeout time.Duration
	// SessionTimeout — таймаут сессии consumer group. Ноль означает
	// значение Sarama по умолчанию. При положительном значении heartbeat
	// выставляется равным SessionTimeout/3, если не переопределён через
	// WithSaramaConfig.
	SessionTimeout time.Duration
	// RetryBackoff — начальная задержка перед повтором обработки батча
	// после ошибки Handler и перед повтором Consume после ошибки группы.
	RetryBackoff time.Duration
	// MaxRetryBackoff — максимальная задержка повтора.
	MaxRetryBackoff time.Duration
	// Net — сетевые таймауты и keepalive.
	Net NetConfig
}

// DefaultConsumerConfig возвращает конфигурацию consumer с разумными
// значениями по умолчанию. Обязательные поля Brokers, GroupID и Topics
// нужно заполнить перед NewConsumer.
func DefaultConsumerConfig() ConsumerConfig {
	return ConsumerConfig{
		AutoOffsetReset:        OffsetEarliest,
		BatchSize:              100,
		BatchFlushTimeout:      100 * time.Millisecond,
		BatchProcessingTimeout: 30 * time.Second,
		RetryBackoff:           time.Second,
		MaxRetryBackoff:        30 * time.Second,
		Net:                    DefaultNetConfig(),
	}
}

// Validate проверяет конфигурацию consumer.
//
//nolint:gocritic // Конфигурация передаётся по значению для удобства публичного API.
func (c ConsumerConfig) Validate() error {
	if err := validateBrokers(c.Brokers); err != nil {
		return err
	}
	if strings.TrimSpace(c.GroupID) == "" {
		return fmt.Errorf("%w: group id must not be empty", ErrInvalidConfig)
	}
	if err := validateTopics(c.Topics); err != nil {
		return err
	}
	if c.AutoOffsetReset != OffsetEarliest && c.AutoOffsetReset != OffsetLatest {
		return fmt.Errorf("%w: unknown auto offset reset %d", ErrInvalidConfig, c.AutoOffsetReset)
	}
	return validateConsumerTimings(&c)
}

func validateBrokers(brokers []string) error {
	if len(brokers) == 0 {
		return fmt.Errorf("%w: brokers must not be empty", ErrInvalidConfig)
	}
	for i, broker := range brokers {
		if strings.TrimSpace(broker) == "" {
			return fmt.Errorf("%w: broker[%d] is empty", ErrInvalidConfig, i)
		}
	}
	return nil
}

func validateTopics(topics []string) error {
	if len(topics) == 0 {
		return fmt.Errorf("%w: topics must not be empty", ErrInvalidConfig)
	}
	seen := make(map[string]struct{}, len(topics))
	for i, topic := range topics {
		if strings.TrimSpace(topic) == "" {
			return fmt.Errorf("%w: topic[%d] is empty", ErrInvalidConfig, i)
		}
		if _, ok := seen[topic]; ok {
			return fmt.Errorf("%w: duplicate topic %q", ErrInvalidConfig, topic)
		}
		seen[topic] = struct{}{}
	}
	return nil
}

func validateConsumerTimings(c *ConsumerConfig) error {
	if c.BatchSize <= 0 {
		return fmt.Errorf("%w: batch size must be > 0", ErrInvalidConfig)
	}
	if c.BatchFlushTimeout <= 0 {
		return fmt.Errorf("%w: batch flush timeout must be > 0", ErrInvalidConfig)
	}
	if c.BatchProcessingTimeout < 0 {
		return fmt.Errorf("%w: batch processing timeout must be >= 0", ErrInvalidConfig)
	}
	if c.SessionTimeout < 0 {
		return fmt.Errorf("%w: session timeout must be >= 0", ErrInvalidConfig)
	}
	if c.RetryBackoff <= 0 {
		return fmt.Errorf("%w: retry backoff must be > 0", ErrInvalidConfig)
	}
	if c.MaxRetryBackoff < c.RetryBackoff {
		return fmt.Errorf("%w: max retry backoff must be >= retry backoff", ErrInvalidConfig)
	}
	return c.Net.validate()
}

func (n NetConfig) validate() error {
	if n.DialTimeout <= 0 {
		return fmt.Errorf("%w: net dial timeout must be > 0", ErrInvalidConfig)
	}
	if n.ReadTimeout <= 0 {
		return fmt.Errorf("%w: net read timeout must be > 0", ErrInvalidConfig)
	}
	if n.WriteTimeout <= 0 {
		return fmt.Errorf("%w: net write timeout must be > 0", ErrInvalidConfig)
	}
	if n.KeepAlive < 0 {
		return fmt.Errorf("%w: net keepalive must be >= 0", ErrInvalidConfig)
	}
	return nil
}

//nolint:gocritic // Конфигурация передаётся по значению для удобства публичного API.
func (c ConsumerConfig) clone() ConsumerConfig {
	c.Brokers = append([]string(nil), c.Brokers...)
	c.Topics = append([]string(nil), c.Topics...)
	return c
}

// ProducerConfig настраивает синхронный producer.
type ProducerConfig struct {
	// Brokers — адреса брокеров Kafka.
	Brokers []string
	// Idempotent включает идемпотентного producer'а. По умолчанию false.
	Idempotent bool
	// Compression задаёт сжатие сообщений.
	Compression Compression
	// MaxMessageBytes — максимальный размер сообщения.
	MaxMessageBytes int
	// Timeout — таймаут ожидания ответа брокера.
	Timeout time.Duration
	// Net — сетевые таймауты и keepalive. ReadTimeout должен быть больше
	// Timeout, иначе клиент оборвёт чтение раньше ответа брокера.
	Net NetConfig
}

const defaultMaxMessageBytes = 64 << 10

// DefaultProducerConfig возвращает конфигурацию producer с разумными
// значениями по умолчанию. Обязательное поле Brokers нужно заполнить перед
// NewProducer.
func DefaultProducerConfig() ProducerConfig {
	return ProducerConfig{
		Compression:     CompressionSnappy,
		MaxMessageBytes: defaultMaxMessageBytes,
		Timeout:         5 * time.Second,
		Net:             DefaultNetConfig(),
	}
}

// Validate проверяет конфигурацию producer.
//
//nolint:gocritic // Конфигурация передаётся по значению для удобства публичного API.
func (p ProducerConfig) Validate() error {
	if err := validateBrokers(p.Brokers); err != nil {
		return err
	}
	switch p.Compression {
	case CompressionNone, CompressionGZIP, CompressionSnappy, CompressionLZ4, CompressionZSTD:
	default:
		return fmt.Errorf("%w: unknown compression %d", ErrInvalidConfig, p.Compression)
	}
	if p.MaxMessageBytes <= 0 {
		return fmt.Errorf("%w: max message bytes must be > 0", ErrInvalidConfig)
	}
	if p.Timeout <= 0 {
		return fmt.Errorf("%w: timeout must be > 0", ErrInvalidConfig)
	}
	if err := p.Net.validate(); err != nil {
		return err
	}
	if p.Net.ReadTimeout <= p.Timeout {
		return fmt.Errorf(
			"%w: net read timeout must be > timeout (read %s, timeout %s)",
			ErrInvalidConfig, p.Net.ReadTimeout, p.Timeout,
		)
	}
	return nil
}

//nolint:gocritic // Конфигурация передаётся по значению для единообразия с ConsumerConfig.
func (p ProducerConfig) clone() ProducerConfig {
	p.Brokers = append([]string(nil), p.Brokers...)
	return p
}
