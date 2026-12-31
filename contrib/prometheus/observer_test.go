package prometheus_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/s-ilyin/kafkabus"
	kafkabusprom "github.com/s-ilyin/kafkabus/contrib/prometheus"
)

func TestNewObserverRegistersAndRejectsDuplicates(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := kafkabusprom.NewObserver(reg)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	if obs == nil {
		t.Fatal("NewObserver returned nil observer")
	}

	if _, err := kafkabusprom.NewObserver(reg); err == nil {
		t.Fatal("NewObserver on same registry returned nil error")
	}

	obs.StartConsumer(context.Background(), kafkabus.ConsumerInfo{GroupID: "g"})

	// Первый набор метрик не должен пострадать от неудачной регистрации
	// второго.
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	if len(families) == 0 {
		t.Fatal("registry is empty after duplicate registration attempt")
	}
}

func TestNewObserverOptions(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := kafkabusprom.NewObserver(reg,
		kafkabusprom.WithNamespace("bus"),
		kafkabusprom.WithDurationBuckets([]float64{5, 0.5}),
		kafkabusprom.WithSessionDurationBuckets([]float64{60, 1}),
		kafkabusprom.WithBatchSizeBuckets([]float64{100, 1}),
		kafkabusprom.WithPartitionBuckets([]float64{8, 1}),
		nil,
	)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	ctx, finish := obs.StartBatch(context.Background(), kafkabus.BatchInfo{
		GroupID: "g",
		Topic:   "t",
		Count:   10,
		Attempt: 1,
	})
	if ctx == nil {
		t.Fatal("StartBatch returned nil context")
	}
	finish(kafkabus.BatchResult{Committed: true})
	finish(kafkabus.BatchResult{Committed: true}) // повторный вызов безопасен

	obs.StartSession(context.Background(), kafkabus.SessionInfo{
		GroupID: "g",
		Claims:  map[string][]int32{"t": {0}},
	})
	obs.EndSession(context.Background(), kafkabus.SessionInfo{GroupID: "g", Duration: time.Second})
	_, finishProduce := obs.StartProduce(context.Background(), kafkabus.ProduceInfo{Count: 1})
	finishProduce(kafkabus.ProduceOutcome{Count: 1})

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	found := false
	for _, family := range families {
		if family.GetName() == "bus_consumer_batch_attempts_total" {
			found = true
		}
	}
	if !found {
		t.Fatal("bus_consumer_batch_attempts_total not found")
	}
	if got := metricValue(t, reg, "bus_consumer_committed_messages_total", map[string]string{
		"group_id": "g",
		"topic":    "t",
	}); got != 10 {
		t.Fatalf("committed messages = %v, want 10", got)
	}

	// Корзины сортируются и применяются к соответствующим гистограммам.
	assertHistogramBounds(t, reg, "bus_consumer_batch_duration_seconds", map[string]string{
		"group_id": "g",
		"topic":    "t",
		"outcome":  "committed",
	}, []float64{0.5, 5})
	assertHistogramBounds(t, reg, "bus_consumer_batch_size_messages", map[string]string{
		"group_id": "g",
		"topic":    "t",
	}, []float64{1, 100})
	assertHistogramBounds(t, reg, "bus_consumer_session_duration_seconds", map[string]string{
		"group_id": "g",
	}, []float64{1, 60})
	assertHistogramBounds(t, reg, "bus_consumer_session_partitions", map[string]string{
		"group_id": "g",
	}, []float64{1, 8})
	assertHistogramBounds(t, reg, "bus_producer_batch_duration_seconds", map[string]string{
		"outcome": "ok",
	}, []float64{0.5, 5})
	assertHistogramBounds(t, reg, "bus_producer_batch_size_messages", nil, []float64{1, 100})
}

func TestNewObserverDefaultRegisterer(t *testing.T) {
	old := prometheus.DefaultRegisterer
	reg := prometheus.NewRegistry()
	prometheus.DefaultRegisterer = reg
	t.Cleanup(func() {
		prometheus.DefaultRegisterer = old
	})

	obs, err := kafkabusprom.NewObserver(nil)
	if err != nil {
		t.Fatalf("NewObserver(nil): %v", err)
	}
	obs.StartConsumer(context.Background(), kafkabus.ConsumerInfo{GroupID: "g"})
	if got := metricValue(t, reg, "kafkabus_consumers_running", map[string]string{"group_id": "g"}); got != 1 {
		t.Fatalf("running = %v, want 1", got)
	}
}

func TestNewObserverRollsBackOnRegistrationError(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	// Конфликт на 9-м коллекторе: предыдущие восемь должны быть откачены.
	conflict := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "kafkabus",
		Name:      "consumer_committed_messages_total",
		Help:      "conflict",
	}, []string{"group_id", "topic"})
	if err := reg.Register(conflict); err != nil {
		t.Fatalf("register conflict: %v", err)
	}
	conflict.WithLabelValues("g", "t").Inc()

	if _, err := kafkabusprom.NewObserver(reg); err == nil {
		t.Fatal("NewObserver() error = nil, want registration error")
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	if len(families) != 1 || families[0].GetName() != "kafkabus_consumer_committed_messages_total" {
		t.Fatalf("registry families = %v, want only conflicting metric", familyNames(families))
	}
}

func TestObserverOptionsIgnoreEmptyValues(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := kafkabusprom.NewObserver(reg,
		kafkabusprom.WithNamespace(""),
		kafkabusprom.WithDurationBuckets(nil),
		kafkabusprom.WithSessionDurationBuckets([]float64{}),
		kafkabusprom.WithBatchSizeBuckets(nil),
		kafkabusprom.WithPartitionBuckets(nil),
	)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	obs.StartSession(context.Background(), kafkabus.SessionInfo{
		GroupID: "g",
		Claims:  map[string][]int32{"t": {0}},
	})
	obs.EndSession(context.Background(), kafkabus.SessionInfo{GroupID: "g", Duration: time.Second})
	_, finish := obs.StartBatch(context.Background(), kafkabus.BatchInfo{
		GroupID: "g",
		Topic:   "t",
		Count:   1,
		Attempt: 1,
	})
	finish(kafkabus.BatchResult{Committed: true})

	// Пустые значения не меняют namespace и корзины по умолчанию.
	assertHistogramBounds(t, reg, "kafkabus_consumer_session_duration_seconds", map[string]string{
		"group_id": "g",
	}, []float64{1, 10, 60, 300, 900, 1800, 3600})
	assertHistogramBounds(t, reg, "kafkabus_consumer_session_partitions", map[string]string{
		"group_id": "g",
	}, []float64{1, 2, 4, 8, 16, 32, 64, 128})
	assertHistogramBounds(t, reg, "kafkabus_consumer_batch_size_messages", map[string]string{
		"group_id": "g",
		"topic":    "t",
	}, []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 3000, 10000})
	assertHistogramBounds(t, reg, "kafkabus_consumer_batch_duration_seconds", map[string]string{
		"group_id": "g",
		"topic":    "t",
		"outcome":  "committed",
	}, []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60})
}

func TestObserverConsumerMetrics(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := kafkabusprom.NewObserver(reg)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	obs.StartConsumer(context.Background(), kafkabus.ConsumerInfo{
		GroupID: "g",
		Topics:  []string{"t1", "t2"},
	})
	if got := metricValue(t, reg, "kafkabus_consumers_running", map[string]string{"group_id": "g"}); got != 1 {
		t.Fatalf("running after start = %v, want 1", got)
	}

	obs.StartSession(context.Background(), kafkabus.SessionInfo{
		GroupID: "g",
		Claims: map[string][]int32{
			"t1": {0, 1},
			"t2": {0},
		},
	})
	if got := metricValue(t, reg, "kafkabus_consumer_sessions_total", map[string]string{"group_id": "g"}); got != 1 {
		t.Fatalf("sessions_total = %v, want 1", got)
	}
	if got := histogramCount(t, reg, "kafkabus_consumer_session_partitions", map[string]string{
		"group_id": "g",
	}); got != 1 {
		t.Fatalf("session partitions count = %d, want 1", got)
	}

	// Нулевая длительность не попадает в гистограмму.
	obs.EndSession(context.Background(), kafkabus.SessionInfo{GroupID: "g"})
	if families, err := reg.Gather(); err != nil {
		t.Fatalf("Gather: %v", err)
	} else {
		for _, family := range families {
			if family.GetName() == "kafkabus_consumer_session_duration_seconds" {
				t.Fatal("zero session duration must not be observed")
			}
		}
	}
	obs.EndSession(context.Background(), kafkabus.SessionInfo{GroupID: "g", Duration: 5 * time.Second})
	if got := histogramCount(t, reg, "kafkabus_consumer_session_duration_seconds", map[string]string{
		"group_id": "g",
	}); got != 1 {
		t.Fatalf("session duration count = %d, want 1", got)
	}

	batchLabels := map[string]string{"group_id": "g", "topic": "t"}

	// Первая попытка: успешный коммит.
	_, finish := obs.StartBatch(context.Background(), kafkabus.BatchInfo{
		GroupID: "g",
		Topic:   "t",
		Count:   10,
		Attempt: 1,
	})
	finish(kafkabus.BatchResult{Committed: true})
	finish(kafkabus.BatchResult{Committed: true}) // повторный вызов безопасен

	if got := metricValue(t, reg, "kafkabus_consumer_batch_attempts_total", map[string]string{
		"group_id": "g",
		"topic":    "t",
		"outcome":  "committed",
	}); got != 1 {
		t.Fatalf("committed attempts = %v, want 1", got)
	}
	if got := metricValue(t, reg, "kafkabus_consumer_committed_messages_total", batchLabels); got != 10 {
		t.Fatalf("committed messages = %v, want 10", got)
	}
	if got := histogramCount(t, reg, "kafkabus_consumer_batch_size_messages", batchLabels); got != 1 {
		t.Fatalf("batch size count = %d, want 1", got)
	}
	if got := histogramCount(t, reg, "kafkabus_consumer_batch_duration_seconds", map[string]string{
		"group_id": "g",
		"topic":    "t",
		"outcome":  "committed",
	}); got != 1 {
		t.Fatalf("batch duration count = %d, want 1", got)
	}

	// Повтор: ошибка, размер батча повторно не наблюдается, retry учитывается.
	_, finishErr := obs.StartBatch(context.Background(), kafkabus.BatchInfo{
		GroupID: "g",
		Topic:   "t",
		Count:   10,
		Attempt: 2,
	})
	finishErr(kafkabus.BatchResult{Err: errors.New("boom")})

	if got := metricValue(t, reg, "kafkabus_consumer_batch_attempts_total", map[string]string{
		"group_id": "g",
		"topic":    "t",
		"outcome":  "error",
	}); got != 1 {
		t.Fatalf("error attempts = %v, want 1", got)
	}
	if got := metricValue(t, reg, "kafkabus_consumer_batch_retries_total", batchLabels); got != 1 {
		t.Fatalf("batch retries = %v, want 1", got)
	}
	if got := histogramCount(t, reg, "kafkabus_consumer_batch_size_messages", batchLabels); got != 1 {
		t.Fatalf("batch size count after retry = %d, want 1", got)
	}
	if got := metricValue(t, reg, "kafkabus_consumer_committed_messages_total", batchLabels); got != 10 {
		t.Fatalf("committed messages after error = %v, want 10", got)
	}

	// Паника классифицируется отдельно от обычной ошибки.
	_, finishPanic := obs.StartBatch(context.Background(), kafkabus.BatchInfo{
		GroupID: "g",
		Topic:   "t",
		Count:   10,
		Attempt: 1,
	})
	finishPanic(kafkabus.BatchResult{Err: &kafkabus.PanicError{Value: "boom"}})
	if got := metricValue(t, reg, "kafkabus_consumer_batch_attempts_total", map[string]string{
		"group_id": "g",
		"topic":    "t",
		"outcome":  "panic",
	}); got != 1 {
		t.Fatalf("panic attempts = %v, want 1", got)
	}

	// Результат без коммита и без ошибки попадает в other.
	_, finishOther := obs.StartBatch(context.Background(), kafkabus.BatchInfo{
		GroupID: "g",
		Topic:   "t",
		Count:   10,
		Attempt: 1,
	})
	finishOther(kafkabus.BatchResult{})
	if got := metricValue(t, reg, "kafkabus_consumer_batch_attempts_total", map[string]string{
		"group_id": "g",
		"topic":    "t",
		"outcome":  "other",
	}); got != 1 {
		t.Fatalf("other attempts = %v, want 1", got)
	}

	obs.ConsumerError(context.Background(), kafkabus.ErrorInfo{
		GroupID: "g",
		Err:     errors.New("rebalance"),
	})
	if got := metricValue(t, reg, "kafkabus_consumer_errors_total", map[string]string{"group_id": "g"}); got != 1 {
		t.Fatalf("consumer errors = %v, want 1", got)
	}

	obs.StopConsumer(context.Background(), kafkabus.ConsumerInfo{GroupID: "g"})
	if got := metricValue(t, reg, "kafkabus_consumers_running", map[string]string{"group_id": "g"}); got != 0 {
		t.Fatalf("running after stop = %v, want 0", got)
	}
}

func TestObserverConsumerLag(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := kafkabusprom.NewObserver(reg)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	obs.PartitionLag(context.Background(), kafkabus.PartitionLagInfo{
		GroupID:       "g",
		Topic:         "t",
		Partition:     2,
		NextOffset:    10,
		HighWaterMark: 17,
		Lag:           7,
	})
	obs.PartitionLag(context.Background(), kafkabus.PartitionLagInfo{
		GroupID:       "g",
		Topic:         "t",
		Partition:     3,
		NextOffset:    5,
		HighWaterMark: 5,
		Lag:           0,
	})
	// Отрицательное значение не попадает в gauge.
	obs.PartitionLag(context.Background(), kafkabus.PartitionLagInfo{
		GroupID:       "g",
		Topic:         "t",
		Partition:     4,
		NextOffset:    10,
		HighWaterMark: 5,
		Lag:           -5,
	})

	if got := metricValue(t, reg, "kafkabus_consumer_lag_messages", map[string]string{
		"group_id":  "g",
		"topic":     "t",
		"partition": "2",
	}); got != 7 {
		t.Fatalf("partition 2 lag = %v, want 7", got)
	}
	if got := metricValue(t, reg, "kafkabus_consumer_lag_messages", map[string]string{
		"group_id":  "g",
		"topic":     "t",
		"partition": "3",
	}); got != 0 {
		t.Fatalf("partition 3 lag = %v, want 0", got)
	}
	if got := metricValue(t, reg, "kafkabus_consumer_lag_messages", map[string]string{
		"group_id":  "g",
		"topic":     "t",
		"partition": "4",
	}); got != 0 {
		t.Fatalf("partition 4 lag = %v, want 0", got)
	}

	// Gauge обновляется, а не накапливается.
	obs.PartitionLag(context.Background(), kafkabus.PartitionLagInfo{
		GroupID:       "g",
		Topic:         "t",
		Partition:     2,
		NextOffset:    15,
		HighWaterMark: 17,
		Lag:           2,
	})
	if got := metricValue(t, reg, "kafkabus_consumer_lag_messages", map[string]string{
		"group_id":  "g",
		"topic":     "t",
		"partition": "2",
	}); got != 2 {
		t.Fatalf("partition 2 lag after update = %v, want 2", got)
	}
}

func TestObserverLastProcessedTimestamp(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := kafkabusprom.NewObserver(reg)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	const metricName = "kafkabus_consumer_last_processed_timestamp_seconds"
	if got := metricValue(t, reg, metricName, nil); got != 0 {
		t.Fatalf("initial timestamp = %v, want 0", got)
	}

	// Неуспешный батч не обновляет timestamp.
	_, finishErr := obs.StartBatch(context.Background(), kafkabus.BatchInfo{
		GroupID: "g",
		Topic:   "t",
		Count:   1,
		Attempt: 1,
	})
	finishErr(kafkabus.BatchResult{Err: errors.New("failed")})
	if got := metricValue(t, reg, metricName, nil); got != 0 {
		t.Fatalf("timestamp after failed batch = %v, want 0", got)
	}

	before := float64(time.Now().UnixNano()) / float64(time.Second)
	_, finishCommit := obs.StartBatch(context.Background(), kafkabus.BatchInfo{
		GroupID: "g",
		Topic:   "t",
		Count:   1,
		Attempt: 1,
	})
	finishCommit(kafkabus.BatchResult{Committed: true})
	after := float64(time.Now().UnixNano()) / float64(time.Second)

	got := metricValue(t, reg, metricName, nil)
	if got < before || got > after {
		t.Fatalf("timestamp after commit = %v, want in [%v, %v]", got, before, after)
	}
}

func TestObserverProducerMetrics(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	obs, err := kafkabusprom.NewObserver(reg)
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}

	_, finishOK := obs.StartProduce(context.Background(), kafkabus.ProduceInfo{Count: 5})
	finishOK(kafkabus.ProduceOutcome{Count: 5})
	finishOK(kafkabus.ProduceOutcome{Count: 5}) // повторный вызов безопасен

	if got := metricValue(t, reg, "kafkabus_producer_batches_total", map[string]string{"outcome": "ok"}); got != 1 {
		t.Fatalf("ok batches = %v, want 1", got)
	}
	if got := metricValue(t, reg, "kafkabus_producer_messages_total", map[string]string{"outcome": "ok"}); got != 5 {
		t.Fatalf("ok messages = %v, want 5", got)
	}
	if got := histogramCount(t, reg, "kafkabus_producer_batch_size_messages", nil); got != 1 {
		t.Fatalf("producer batch size count = %d, want 1", got)
	}
	if got := histogramCount(t, reg, "kafkabus_producer_batch_duration_seconds", map[string]string{
		"outcome": "ok",
	}); got != 1 {
		t.Fatalf("producer duration count = %d, want 1", got)
	}

	// Частичный успех.
	_, finishPartial := obs.StartProduce(context.Background(), kafkabus.ProduceInfo{Count: 5})
	finishPartial(kafkabus.ProduceOutcome{
		Count:  5,
		Failed: 2,
		Err:    errors.New("partial"),
	})
	if got := metricValue(t, reg, "kafkabus_producer_batches_total", map[string]string{"outcome": "partial"}); got != 1 {
		t.Fatalf("partial batches = %v, want 1", got)
	}
	if got := metricValue(t, reg, "kafkabus_producer_messages_total", map[string]string{"outcome": "ok"}); got != 8 {
		t.Fatalf("ok messages after partial = %v, want 8", got)
	}
	if got := metricValue(t, reg, "kafkabus_producer_messages_total", map[string]string{"outcome": "failed"}); got != 2 {
		t.Fatalf("failed messages after partial = %v, want 2", got)
	}

	// Общая ошибка без разбивки по сообщениям: все сообщения неуспешны.
	_, finishErr := obs.StartProduce(context.Background(), kafkabus.ProduceInfo{Count: 4})
	finishErr(kafkabus.ProduceOutcome{Count: 4, Err: errors.New("send")})
	if got := metricValue(t, reg, "kafkabus_producer_batches_total", map[string]string{"outcome": "error"}); got != 1 {
		t.Fatalf("error batches = %v, want 1", got)
	}
	if got := metricValue(t, reg, "kafkabus_producer_messages_total", map[string]string{"outcome": "failed"}); got != 6 {
		t.Fatalf("failed messages after error = %v, want 6", got)
	}
	if got := histogramCount(t, reg, "kafkabus_producer_batch_size_messages", nil); got != 3 {
		t.Fatalf("producer batch size count = %d, want 3", got)
	}

	// Ошибка при Failed == Count остаётся error.
	_, finishAllFailed := obs.StartProduce(context.Background(), kafkabus.ProduceInfo{Count: 2})
	finishAllFailed(kafkabus.ProduceOutcome{
		Count:  2,
		Failed: 2,
		Err:    errors.New("all failed"),
	})
	if got := metricValue(t, reg, "kafkabus_producer_batches_total", map[string]string{"outcome": "error"}); got != 2 {
		t.Fatalf("error batches = %v, want 2", got)
	}
	if got := metricValue(t, reg, "kafkabus_producer_messages_total", map[string]string{"outcome": "failed"}); got != 8 {
		t.Fatalf("failed messages = %v, want 8", got)
	}
}

func assertHistogramBounds(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
	labels map[string]string,
	want []float64,
) {
	t.Helper()

	got := histogramBounds(t, reg, name, labels)
	if !slices.Equal(got, want) {
		t.Fatalf("%s bounds = %v, want %v", name, got, want)
	}
}

func histogramBounds(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
	labels map[string]string,
) []float64 {
	t.Helper()

	metric := findMetric(t, reg, name, labels)
	if metric.Histogram == nil {
		t.Fatalf("metric %s is not histogram", name)
	}
	bounds := make([]float64, 0, len(metric.Histogram.Bucket))
	for _, bucket := range metric.Histogram.Bucket {
		if math.IsInf(bucket.GetUpperBound(), 1) {
			continue
		}
		bounds = append(bounds, bucket.GetUpperBound())
	}
	return bounds
}

func familyNames(families []*dto.MetricFamily) []string {
	names := make([]string, 0, len(families))
	for _, family := range families {
		names = append(names, family.GetName())
	}
	return names
}

func findMetric(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) *dto.Metric {
	t.Helper()

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if labelsMatch(metric.GetLabel(), labels) {
				return metric
			}
		}
	}
	t.Fatalf("metric %s with labels %v not found", name, labels)
	return nil
}

func labelsMatch(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(pairs) != len(want) {
		return false
	}
	for _, pair := range pairs {
		if want[pair.GetName()] != pair.GetValue() {
			return false
		}
	}
	return true
}

func metricValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()

	metric := findMetric(t, reg, name, labels)
	switch {
	case metric.Counter != nil:
		return metric.Counter.GetValue()
	case metric.Gauge != nil:
		return metric.Gauge.GetValue()
	case metric.Untyped != nil:
		return metric.Untyped.GetValue()
	default:
		t.Fatalf("metric %s is not counter/gauge", name)
		return 0
	}
}

func histogramCount(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) uint64 {
	t.Helper()

	metric := findMetric(t, reg, name, labels)
	if metric.Histogram == nil {
		t.Fatalf("metric %s is not histogram", name)
	}
	return metric.Histogram.GetSampleCount()
}
