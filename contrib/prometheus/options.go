// Package prometheus предоставляет Prometheus-адаптер наблюдаемости kafkabus.
//
// Пакет не добавляется в зависимости ядра kafkabus и подключается отдельным
// Go-модулем.
package prometheus

import "slices"

const defaultNamespace = "kafkabus"

var (
	defaultDurationBuckets        = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}
	defaultSessionDurationBuckets = []float64{1, 10, 60, 300, 900, 1800, 3600}
	defaultBatchSizeBuckets       = []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 3000, 10000}
	defaultPartitionBuckets       = []float64{1, 2, 4, 8, 16, 32, 64, 128}
)

type options struct {
	namespace              string
	durationBuckets        []float64
	sessionDurationBuckets []float64
	batchSizeBuckets       []float64
	partitionBuckets       []float64
}

func defaultOptions() options {
	return options{
		namespace:              defaultNamespace,
		durationBuckets:        append([]float64(nil), defaultDurationBuckets...),
		sessionDurationBuckets: append([]float64(nil), defaultSessionDurationBuckets...),
		batchSizeBuckets:       append([]float64(nil), defaultBatchSizeBuckets...),
		partitionBuckets:       append([]float64(nil), defaultPartitionBuckets...),
	}
}

// Option настраивает Prometheus-адаптер.
type Option func(*options)

// WithNamespace задаёт префикс имён метрик. По умолчанию используется
// "kafkabus". Пустое значение игнорируется.
func WithNamespace(namespace string) Option {
	return func(o *options) {
		if namespace != "" {
			o.namespace = namespace
		}
	}
}

// WithDurationBuckets задаёт корзины гистограмм длительности обработки батча
// и отправки в секундах. Пустой список игнорируется.
func WithDurationBuckets(buckets []float64) Option {
	return func(o *options) {
		if len(buckets) > 0 {
			o.durationBuckets = sortedCopy(buckets)
		}
	}
}

// WithSessionDurationBuckets задаёт корзины гистограммы длительности сессии
// consumer group в секундах. Пустой список игнорируется.
func WithSessionDurationBuckets(buckets []float64) Option {
	return func(o *options) {
		if len(buckets) > 0 {
			o.sessionDurationBuckets = sortedCopy(buckets)
		}
	}
}

// WithBatchSizeBuckets задаёт корзины гистограмм размера батча в сообщениях.
// Пустой список игнорируется.
func WithBatchSizeBuckets(buckets []float64) Option {
	return func(o *options) {
		if len(buckets) > 0 {
			o.batchSizeBuckets = sortedCopy(buckets)
		}
	}
}

// WithPartitionBuckets задаёт корзины гистограммы числа партиций, назначенных
// consumer group в сессии. Пустой список игнорируется.
func WithPartitionBuckets(buckets []float64) Option {
	return func(o *options) {
		if len(buckets) > 0 {
			o.partitionBuckets = sortedCopy(buckets)
		}
	}
}

func sortedCopy(buckets []float64) []float64 {
	result := append([]float64(nil), buckets...)
	slices.Sort(result)
	return result
}
