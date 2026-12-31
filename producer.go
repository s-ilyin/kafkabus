package kafkabus

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

type syncProducer interface {
	SendMessages(messages []*sarama.ProducerMessage) error
	Close() error
}

// Producer — синхронный Kafka producer с пакетной отправкой.
type Producer struct {
	producer  syncProducer
	observer  *observerRuntime
	mu        sync.RWMutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

// NewProducer создаёт producer.
//
//nolint:gocritic // Конфигурация передаётся по значению для удобства публичного API.
func NewProducer(cfg ProducerConfig, opts ...Option) (*Producer, error) {
	cfg = cfg.clone()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	parsedOpts, err := applyOptions(opts)
	if err != nil {
		return nil, fmt.Errorf("%w: apply options: %w", ErrInvalidConfig, err)
	}
	saramaCfg, err := buildProducerSaramaConfig(cfg, parsedOpts.saramaConfig)
	if err != nil {
		return nil, err
	}
	producer, err := sarama.NewSyncProducer(cfg.Brokers, saramaCfg)
	if err != nil {
		return nil, fmt.Errorf("create sync producer: %w", err)
	}
	return newProducerWith(producer, parsedOpts), nil
}

func newProducerWith(producer syncProducer, opts options) *Producer {
	return &Producer{
		producer: producer,
		observer: newObserverRuntime(opts.observer, opts.observerPanicHandler),
	}
}

//nolint:gocritic // Конфигурация передаётся по значению для единообразия с NewProducer.
func buildProducerSaramaConfig(
	cfg ProducerConfig,
	configure []func(*sarama.Config) error,
) (*sarama.Config, error) {
	saramaCfg := sarama.NewConfig()
	saramaCfg.ClientID = "kafkabus"
	saramaCfg.Producer.RequiredAcks = sarama.WaitForAll
	saramaCfg.Producer.Retry.Max = 3
	saramaCfg.Producer.Retry.Backoff = 100 * time.Millisecond
	saramaCfg.Producer.Idempotent = cfg.Idempotent
	saramaCfg.Producer.Compression = compressionCodec(cfg.Compression)
	saramaCfg.Producer.MaxMessageBytes = cfg.MaxMessageBytes
	saramaCfg.Producer.Timeout = cfg.Timeout
	saramaCfg.Producer.Partitioner = sarama.NewHashPartitioner
	saramaCfg.Producer.Return.Successes = true
	saramaCfg.Producer.Return.Errors = true
	saramaCfg.Net.KeepAlive = cfg.Net.KeepAlive
	saramaCfg.Net.DialTimeout = cfg.Net.DialTimeout
	saramaCfg.Net.ReadTimeout = cfg.Net.ReadTimeout
	saramaCfg.Net.WriteTimeout = cfg.Net.WriteTimeout

	for _, fn := range configure {
		if err := fn(saramaCfg); err != nil {
			return nil, fmt.Errorf("%w: configure sarama: %w", ErrInvalidConfig, err)
		}
	}
	// WaitForAll — инвариант at-least-once: без подтверждения всех
	// синхронизированных реплик сообщение может потеряться при отказе брокера.
	// SyncProducer требует Successes, а идемпотентность — не более одного
	// открытого запроса на соединение.
	saramaCfg.Producer.RequiredAcks = sarama.WaitForAll
	if saramaCfg.Producer.Idempotent {
		saramaCfg.Net.MaxOpenRequests = 1
	}
	saramaCfg.Producer.Return.Successes = true
	saramaCfg.Producer.Return.Errors = true
	if err := saramaCfg.Validate(); err != nil {
		return nil, fmt.Errorf("%w: sarama config: %w", ErrInvalidConfig, err)
	}
	if saramaCfg.Net.ReadTimeout <= saramaCfg.Producer.Timeout {
		return nil, fmt.Errorf(
			"%w: sarama config: net read timeout %s must be > producer timeout %s",
			ErrInvalidConfig, saramaCfg.Net.ReadTimeout, saramaCfg.Producer.Timeout,
		)
	}
	return saramaCfg, nil
}

func compressionCodec(compression Compression) sarama.CompressionCodec {
	switch compression {
	case CompressionGZIP:
		return sarama.CompressionGZIP
	case CompressionSnappy:
		return sarama.CompressionSnappy
	case CompressionLZ4:
		return sarama.CompressionLZ4
	case CompressionZSTD:
		return sarama.CompressionZSTD
	case CompressionNone:
		return sarama.CompressionNone
	default:
		return sarama.CompressionNone
	}
}

// ProduceBatch отправляет батч сообщений и возвращает результат для каждого
// входного сообщения в том же порядке.
//
// Если хотя бы одно сообщение не отправлено, возвращается ненулевая ошибка,
// а соответствующий ProduceResult содержит Error. Успешные сообщения имеют
// Error == nil и заполненные Partition/Offset. Контекст проверяется до начала
// отправки; Sarama SyncProducer не умеет прерывать уже начатый сетевой вызов,
// поэтому отмена во время SendMessages не прерывает его.
func (p *Producer) ProduceBatch(ctx context.Context, messages []Message) ([]ProduceResult, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if len(messages) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("kafkabus: produce batch: %w", err)
	}
	if err := validateProduceMessages(messages); err != nil {
		return nil, err
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, ErrClosed
	}

	_, finish := p.observer.startProduce(ctx, ProduceInfo{Count: len(messages)})
	saramaMessages := buildProducerMessages(messages)
	sendErr := p.producer.SendMessages(saramaMessages)
	results, resultErr := buildProduceResults(messages, saramaMessages, sendErr)
	finish(ProduceOutcome{
		Count:  len(messages),
		Failed: countFailed(results),
		Err:    resultErr,
	})
	return results, resultErr
}

func validateProduceMessages(messages []Message) error {
	for i := range messages {
		if strings.TrimSpace(messages[i].Topic) == "" {
			return fmt.Errorf("%w: message %d: topic is required", ErrInvalidMessage, i)
		}
	}
	return nil
}

func buildProducerMessages(messages []Message) []*sarama.ProducerMessage {
	result := make([]*sarama.ProducerMessage, len(messages))
	for i := range messages {
		msg := &messages[i]
		headers := make([]sarama.RecordHeader, len(msg.Headers))
		for j := range msg.Headers {
			header := &msg.Headers[j]
			headers[j] = sarama.RecordHeader{
				Key:   []byte(header.Key),
				Value: bytes.Clone(header.Value),
			}
		}
		producerMessage := &sarama.ProducerMessage{
			Topic:   msg.Topic,
			Key:     sarama.ByteEncoder(bytes.Clone(msg.Key)),
			Value:   sarama.ByteEncoder(bytes.Clone(msg.Value)),
			Headers: headers,
		}
		if !msg.Timestamp.IsZero() {
			producerMessage.Timestamp = msg.Timestamp
		}
		result[i] = producerMessage
	}
	return result
}

func buildProduceResults(
	messages []Message,
	saramaMessages []*sarama.ProducerMessage,
	sendErr error,
) ([]ProduceResult, error) {
	results := newProduceResults(messages, saramaMessages)
	if sendErr == nil {
		return results, nil
	}
	var producerErrors sarama.ProducerErrors
	if !errors.As(sendErr, &producerErrors) || len(producerErrors) == 0 {
		results = markProduceBatchFailed(results, sendErr)
		return results, fmt.Errorf("kafkabus: produce batch: %w", sendErr)
	}
	return applyProducerErrors(results, saramaMessages, producerErrors, sendErr)
}

func newProduceResults(
	messages []Message,
	saramaMessages []*sarama.ProducerMessage,
) []ProduceResult {
	results := make([]ProduceResult, len(messages))
	for i := range messages {
		results[i].Topic = messages[i].Topic
		if i < len(saramaMessages) && saramaMessages[i] != nil {
			results[i].Partition = saramaMessages[i].Partition
			results[i].Offset = saramaMessages[i].Offset
		}
	}
	return results
}

func markProduceBatchFailed(results []ProduceResult, err error) []ProduceResult {
	for i := range results {
		results[i].Error = err
	}
	return results
}

func applyProducerErrors(
	results []ProduceResult,
	saramaMessages []*sarama.ProducerMessage,
	producerErrors sarama.ProducerErrors,
	sendErr error,
) ([]ProduceResult, error) {
	indexByMessage := make(map[*sarama.ProducerMessage]int, len(saramaMessages))
	for i, msg := range saramaMessages {
		indexByMessage[msg] = i
	}
	errs := make([]error, 0, len(producerErrors))
	mapped := false
	for _, producerErr := range producerErrors {
		if producerErr == nil || producerErr.Err == nil {
			continue
		}
		idx, ok := indexByMessage[producerErr.Msg]
		if !ok || idx >= len(results) {
			errs = append(errs, fmt.Errorf("kafkabus: produce message: %w", producerErr.Err))
			continue
		}
		mapped = true
		result := &results[idx]
		if producerErr.Msg != nil {
			result.Topic = producerErr.Msg.Topic
			result.Partition = producerErr.Msg.Partition
			result.Offset = producerErr.Msg.Offset
		}
		result.Error = producerErr.Err
		errs = append(errs, fmt.Errorf(
			"kafkabus: produce message %d (topic %q): %w",
			idx, result.Topic, producerErr.Err,
		))
	}
	if !mapped {
		results = markProduceBatchFailed(results, sendErr)
		return results, fmt.Errorf("kafkabus: produce batch: %w", sendErr)
	}
	return results, errors.Join(errs...)
}

func countFailed(results []ProduceResult) int {
	failed := 0
	for i := range results {
		if results[i].Error != nil {
			failed++
		}
	}
	return failed
}

// Close закрывает producer. Повторные вызовы возвращают результат первого
// закрытия.
func (p *Producer) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.mu.Unlock()
		if err := p.producer.Close(); err != nil {
			p.closeErr = fmt.Errorf("close producer: %w", err)
		}
	})
	return p.closeErr
}
