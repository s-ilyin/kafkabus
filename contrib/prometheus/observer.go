package prometheus

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/s-ilyin/kafkabus"
)

const (
	outcomeOK        = "ok"
	outcomeFailed    = "failed"
	outcomeError     = "error"
	outcomePartial   = "partial"
	outcomeCommitted = "committed"
	outcomePanic     = "panic"
	outcomeOther     = "other"

	labelGroupID   = "group_id"
	labelTopic     = "topic"
	labelPartition = "partition"
	labelOutcome   = "outcome"
)

// Observer реализует kafkabus.Observer и записывает Prometheus-метрики.
//
// Метрики consumer:
//   - <ns>_consumers_running{group_id};
//   - <ns>_consumer_sessions_total{group_id};
//   - <ns>_consumer_session_duration_seconds{group_id};
//   - <ns>_consumer_session_partitions{group_id};
//   - <ns>_consumer_batch_attempts_total{group_id, topic, outcome};
//   - <ns>_consumer_batch_duration_seconds{group_id, topic, outcome};
//   - <ns>_consumer_batch_size_messages{group_id, topic};
//   - <ns>_consumer_batch_retries_total{group_id, topic};
//   - <ns>_consumer_committed_messages_total{group_id, topic};
//   - <ns>_consumer_errors_total{group_id};
//   - <ns>_consumer_lag_messages{group_id, topic, partition};
//   - <ns>_consumer_last_processed_timestamp_seconds.
//
// Метрики producer:
//   - <ns>_producer_batches_total{outcome};
//   - <ns>_producer_batch_duration_seconds{outcome};
//   - <ns>_producer_batch_size_messages;
//   - <ns>_producer_messages_total{outcome}.
//
// По умолчанию <ns> = "kafkabus". В outcome батча consumer используются
// значения committed, error, panic и other; в outcome producer — ok, partial и
// error. В метках нет offset, текста ошибки и ключа сообщения.
type Observer struct {
	consumer consumerMetrics
	producer producerMetrics
}

type consumerMetrics struct {
	running                *prometheus.GaugeVec
	sessionsTotal          *prometheus.CounterVec
	sessionDuration        *prometheus.HistogramVec
	sessionPartitions      *prometheus.HistogramVec
	batchAttempts          *prometheus.CounterVec
	batchDuration          *prometheus.HistogramVec
	batchSize              *prometheus.HistogramVec
	batchRetries           *prometheus.CounterVec
	committedMessages      *prometheus.CounterVec
	errors                 *prometheus.CounterVec
	lag                    *prometheus.GaugeVec
	lastProcessedTimestamp prometheus.Gauge
}

type producerMetrics struct {
	batchesTotal  *prometheus.CounterVec
	batchDuration *prometheus.HistogramVec
	batchSize     prometheus.Histogram
	messagesTotal *prometheus.CounterVec
}

var (
	_ kafkabus.Observer    = (*Observer)(nil)
	_ kafkabus.LagObserver = (*Observer)(nil)
)

// NewObserver создаёт Observer, регистрирует его метрики в reg и возвращает
// готовый kafkabus.Observer. Если reg == nil, используется
// prometheus.DefaultRegisterer. При ошибке регистрации уже
// зарегистрированные коллекторы откатываются.
func NewObserver(reg prometheus.Registerer, opts ...Option) (*Observer, error) {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}

	cfg := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	observer := buildObserver(&cfg)
	collectors := observer.collectors()
	for i, collector := range collectors {
		if err := reg.Register(collector); err != nil {
			for _, registered := range collectors[:i] {
				reg.Unregister(registered)
			}
			return nil, fmt.Errorf("register kafkabus prometheus metrics: %w", err)
		}
	}

	return observer, nil
}

func buildObserver(cfg *options) *Observer {
	return &Observer{
		consumer: newConsumerMetrics(cfg),
		producer: newProducerMetrics(cfg),
	}
}

func newConsumerMetrics(cfg *options) consumerMetrics {
	return consumerMetrics{
		running: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: cfg.namespace,
			Name:      "consumers_running",
			Help:      "Количество запущенных consumer kafkabus по consumer group.",
		}, []string{labelGroupID}),
		sessionsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_sessions_total",
			Help:      "Общее количество начатых сессий consumer group.",
		}, []string{labelGroupID}),
		sessionDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_session_duration_seconds",
			Help:      "Длительность сессий consumer group в секундах.",
			Buckets:   cfg.sessionDurationBuckets,
		}, []string{labelGroupID}),
		sessionPartitions: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_session_partitions",
			Help:      "Количество партиций, назначенных сессии consumer group.",
			Buckets:   cfg.partitionBuckets,
		}, []string{labelGroupID}),
		batchAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_batch_attempts_total",
			Help:      "Общее количество попыток обработки батчей по результату.",
		}, []string{labelGroupID, labelTopic, labelOutcome}),
		batchDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_batch_duration_seconds",
			Help:      "Длительность одной попытки обработки батча в секундах.",
			Buckets:   cfg.durationBuckets,
		}, []string{labelGroupID, labelTopic, labelOutcome}),
		batchSize: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_batch_size_messages",
			Help:      "Количество сообщений в батче на первой попытке.",
			Buckets:   cfg.batchSizeBuckets,
		}, []string{labelGroupID, labelTopic}),
		batchRetries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_batch_retries_total",
			Help:      "Общее количество повторных попыток обработки батчей.",
		}, []string{labelGroupID, labelTopic}),
		committedMessages: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_committed_messages_total",
			Help:      "Общее количество сообщений в успешно закоммиченных батчах.",
		}, []string{labelGroupID, labelTopic}),
		errors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_errors_total",
			Help:      "Общее количество ошибок Consume consumer group.",
		}, []string{labelGroupID}),
		lag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_lag_messages",
			Help:      "Текущее отставание consumer по партиции в сообщениях.",
		}, []string{labelGroupID, labelTopic, labelPartition}),
		lastProcessedTimestamp: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: cfg.namespace,
			Name:      "consumer_last_processed_timestamp_seconds",
			Help:      "Unix timestamp последнего успешно закоммиченного батча в секундах.",
		}),
	}
}

func newProducerMetrics(cfg *options) producerMetrics {
	return producerMetrics{
		batchesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "producer_batches_total",
			Help:      "Общее количество вызовов ProduceBatch по результату.",
		}, []string{labelOutcome}),
		batchDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "producer_batch_duration_seconds",
			Help:      "Длительность вызовов ProduceBatch в секундах.",
			Buckets:   cfg.durationBuckets,
		}, []string{labelOutcome}),
		batchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Name:      "producer_batch_size_messages",
			Help:      "Количество сообщений в вызовах ProduceBatch.",
			Buckets:   cfg.batchSizeBuckets,
		}),
		messagesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Name:      "producer_messages_total",
			Help:      "Общее количество отправленных сообщений по результату.",
		}, []string{labelOutcome}),
	}
}

func (o *Observer) collectors() []prometheus.Collector {
	return []prometheus.Collector{
		o.consumer.running,
		o.consumer.sessionsTotal,
		o.consumer.sessionDuration,
		o.consumer.sessionPartitions,
		o.consumer.batchAttempts,
		o.consumer.batchDuration,
		o.consumer.batchSize,
		o.consumer.batchRetries,
		o.consumer.committedMessages,
		o.consumer.errors,
		o.consumer.lag,
		o.consumer.lastProcessedTimestamp,
		o.producer.batchesTotal,
		o.producer.batchDuration,
		o.producer.batchSize,
		o.producer.messagesTotal,
	}
}

// StartConsumer реализует kafkabus.Observer.
func (o *Observer) StartConsumer(_ context.Context, info kafkabus.ConsumerInfo) {
	o.consumer.running.WithLabelValues(info.GroupID).Inc()
}

// StopConsumer реализует kafkabus.Observer.
func (o *Observer) StopConsumer(_ context.Context, info kafkabus.ConsumerInfo) {
	o.consumer.running.WithLabelValues(info.GroupID).Dec()
}

// StartSession реализует kafkabus.Observer.
func (o *Observer) StartSession(_ context.Context, info kafkabus.SessionInfo) {
	o.consumer.sessionsTotal.WithLabelValues(info.GroupID).Inc()
	o.consumer.sessionPartitions.WithLabelValues(info.GroupID).
		Observe(float64(countClaims(info.Claims)))
}

// EndSession реализует kafkabus.Observer.
func (o *Observer) EndSession(_ context.Context, info kafkabus.SessionInfo) {
	if info.Duration > 0 {
		o.consumer.sessionDuration.WithLabelValues(info.GroupID).
			Observe(info.Duration.Seconds())
	}
}

// StartBatch реализует kafkabus.Observer.
func (o *Observer) StartBatch(
	ctx context.Context,
	info kafkabus.BatchInfo,
) (context.Context, func(kafkabus.BatchResult)) {
	groupID := info.GroupID
	topic := info.Topic
	count := info.Count
	attempt := info.Attempt
	startedAt := time.Now()

	var once sync.Once
	return ctx, func(result kafkabus.BatchResult) {
		once.Do(func() {
			o.finishBatch(groupID, topic, count, attempt, startedAt, result)
		})
	}
}

func (o *Observer) finishBatch(
	groupID, topic string,
	count, attempt int,
	startedAt time.Time,
	result kafkabus.BatchResult,
) {
	outcome := batchOutcome(result)
	o.consumer.batchAttempts.WithLabelValues(groupID, topic, outcome).Inc()
	o.consumer.batchDuration.WithLabelValues(groupID, topic, outcome).
		Observe(time.Since(startedAt).Seconds())
	if attempt <= 1 {
		o.consumer.batchSize.WithLabelValues(groupID, topic).Observe(float64(count))
	} else {
		o.consumer.batchRetries.WithLabelValues(groupID, topic).Inc()
	}
	if result.Committed {
		o.consumer.committedMessages.WithLabelValues(groupID, topic).Add(float64(count))
		o.consumer.lastProcessedTimestamp.Set(float64(time.Now().UnixNano()) / float64(time.Second))
	}
}

// ConsumerError реализует kafkabus.Observer.
func (o *Observer) ConsumerError(_ context.Context, info kafkabus.ErrorInfo) {
	o.consumer.errors.WithLabelValues(info.GroupID).Inc()
}

// PartitionLag реализует kafkabus.LagObserver.
func (o *Observer) PartitionLag(_ context.Context, info kafkabus.PartitionLagInfo) {
	lag := max(info.Lag, int64(0))
	o.consumer.lag.WithLabelValues(
		info.GroupID,
		info.Topic,
		strconv.FormatInt(int64(info.Partition), 10),
	).Set(float64(lag))
}

// StartProduce реализует kafkabus.Observer.
func (o *Observer) StartProduce(
	ctx context.Context,
	_ kafkabus.ProduceInfo,
) (context.Context, func(kafkabus.ProduceOutcome)) {
	startedAt := time.Now()

	var once sync.Once
	return ctx, func(outcome kafkabus.ProduceOutcome) {
		once.Do(func() {
			o.finishProduce(startedAt, outcome)
		})
	}
}

func (o *Observer) finishProduce(startedAt time.Time, outcome kafkabus.ProduceOutcome) {
	label := produceOutcome(outcome)
	o.producer.batchesTotal.WithLabelValues(label).Inc()
	o.producer.batchDuration.WithLabelValues(label).Observe(time.Since(startedAt).Seconds())
	o.producer.batchSize.Observe(float64(outcome.Count))

	failed := failedMessages(outcome)
	if succeeded := outcome.Count - failed; succeeded > 0 {
		o.producer.messagesTotal.WithLabelValues(outcomeOK).Add(float64(succeeded))
	}
	if failed > 0 {
		o.producer.messagesTotal.WithLabelValues(outcomeFailed).Add(float64(failed))
	}
}

func countClaims(claims map[string][]int32) int {
	total := 0
	for _, partitions := range claims {
		total += len(partitions)
	}
	return total
}

func batchOutcome(result kafkabus.BatchResult) string {
	switch {
	case result.Committed:
		return outcomeCommitted
	case isPanicErr(result.Err):
		return outcomePanic
	case result.Err != nil:
		return outcomeError
	default:
		return outcomeOther
	}
}

func isPanicErr(err error) bool {
	var panicErr *kafkabus.PanicError
	return errors.As(err, &panicErr)
}

func produceOutcome(outcome kafkabus.ProduceOutcome) string {
	failed := failedMessages(outcome)
	switch {
	case failed == 0 && outcome.Err == nil:
		return outcomeOK
	case failed >= outcome.Count:
		return outcomeError
	default:
		return outcomePartial
	}
}

func failedMessages(outcome kafkabus.ProduceOutcome) int {
	if outcome.Failed > 0 {
		return outcome.Failed
	}
	if outcome.Err != nil {
		return outcome.Count
	}
	return 0
}
