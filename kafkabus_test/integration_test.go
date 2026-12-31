//go:build kafkabus_integration

package kafkabus_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/s-ilyin/kafkabus"
)

func TestIntegrationProducerConsumerRoundTrip(t *testing.T) {
	brokers := integrationBrokers(t)
	admin := newIntegrationAdmin(t, brokers)

	for _, tt := range []struct {
		name       string
		idempotent bool
	}{
		{name: "at least once", idempotent: false},
		{name: "idempotent", idempotent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			roundTrip(t, brokers, admin, tt.idempotent)
		})
	}
}

func roundTrip(t *testing.T, brokers []string, admin sarama.ClusterAdmin, idempotent bool) {
	t.Helper()

	const partitions int32 = 3
	topic := createIntegrationTopic(t, admin, "roundtrip", partitions)

	producerCfg := kafkabus.DefaultProducerConfig()
	producerCfg.Brokers = brokers
	producerCfg.Idempotent = idempotent
	producer, err := kafkabus.NewProducer(producerCfg)
	if err != nil {
		t.Fatalf("NewProducer() error = %v", err)
	}
	t.Cleanup(func() {
		if err := producer.Close(); err != nil {
			t.Errorf("producer.Close() error = %v", err)
		}
	})

	const keyCount = 5
	const perKey = 3
	total := keyCount * perKey
	timestamp := time.Unix(1700000000, 0).UTC()
	messages := make([]kafkabus.Message, 0, total)
	for i := range perKey {
		for k := range keyCount {
			key := fmt.Sprintf("key-%d", k)
			messages = append(messages, kafkabus.Message{
				Topic: topic,
				Key:   []byte(key),
				Value: []byte(fmt.Sprintf("%s-value-%d", key, i)),
				Headers: []kafkabus.Header{
					{Key: "source", Value: []byte("integration")},
					{Key: "index", Value: []byte(strconv.Itoa(i))},
				},
				Timestamp: timestamp,
			})
		}
	}

	results, err := producer.ProduceBatch(t.Context(), messages)
	if err != nil {
		t.Fatalf("ProduceBatch() error = %v", err)
	}
	if len(results) != total {
		t.Fatalf("len(results) = %d, want %d", len(results), total)
	}

	partitionByKey := make(map[string]int32, keyCount)
	expectedByValue := make(map[string]kafkabus.Message, total)
	for i, result := range results {
		if result.Error != nil {
			t.Fatalf("results[%d].Error = %v", i, result.Error)
		}
		if result.Topic != topic {
			t.Fatalf("results[%d].Topic = %q, want %q", i, result.Topic, topic)
		}
		if result.Partition < 0 || result.Partition >= partitions {
			t.Fatalf("results[%d].Partition = %d, want [0,%d)", i, result.Partition, partitions)
		}
		if result.Offset < 0 {
			t.Fatalf("results[%d].Offset = %d, want >= 0", i, result.Offset)
		}
		key := string(messages[i].Key)
		if partition, ok := partitionByKey[key]; ok && partition != result.Partition {
			t.Fatalf("key %q went to partitions %d and %d", key, partition, result.Partition)
		}
		partitionByKey[key] = result.Partition
		expectedByValue[string(messages[i].Value)] = messages[i]
	}

	groupID := uniqueIntegrationName("group-roundtrip")
	cfg := newIntegrationConsumerConfig(brokers, groupID, topic)
	cfg.BatchSize = 4
	received := make(chan kafkabus.Message, total)
	observer := &sessionObserver{}
	consumer, err := kafkabus.NewConsumer(cfg, kafkabus.HandlerFunc(func(ctx context.Context, msgs []kafkabus.Message) error {
		for i := range msgs {
			select {
			case received <- msgs[i]:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}), kafkabus.WithObserver(observer))
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	cleanupConsumer(t, consumer)
	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("consumer.Start() error = %v", err)
	}

	seen := make(map[string]kafkabus.Message, total)
	timeout := time.After(30 * time.Second)
	for len(seen) < total {
		select {
		case msg := <-received:
			value := string(msg.Value)
			if _, ok := seen[value]; ok {
				continue
			}
			seen[value] = msg
		case <-timeout:
			t.Fatalf("received %d/%d messages", len(seen), total)
		}
	}

	for value := range seen {
		msg := seen[value]
		expected, ok := expectedByValue[value]
		if !ok {
			t.Fatalf("unexpected message value %q", value)
		}
		if msg.Topic != topic {
			t.Fatalf("message %q topic = %q, want %q", value, msg.Topic, topic)
		}
		if !bytes.Equal(msg.Key, expected.Key) {
			t.Fatalf("message %q key = %q, want %q", value, msg.Key, expected.Key)
		}
		if msg.Partition != partitionByKey[string(expected.Key)] {
			t.Fatalf("message %q partition = %d, want %d", value, msg.Partition, partitionByKey[string(expected.Key)])
		}
		if msg.Offset < 0 {
			t.Fatalf("message %q offset = %d, want >= 0", value, msg.Offset)
		}
		if !reflect.DeepEqual(msg.Headers, expected.Headers) {
			t.Fatalf("message %q headers = %+v, want %+v", value, msg.Headers, expected.Headers)
		}
		if !msg.Timestamp.Equal(timestamp) {
			t.Fatalf("message %q timestamp = %v, want %v", value, msg.Timestamp, timestamp)
		}
	}

	waitForCommitted(t, admin, groupID, topic, partitions, int64(total))
	waitForCondition(t, "consumer lag was not reported for all partitions or did not reach 0", func() bool {
		return observer.observedPartitions() == int(partitions) && observer.totalLag() == 0
	})
}

func TestIntegrationStopDoesNotCommitUnfinishedBatch(t *testing.T) {
	brokers := integrationBrokers(t)
	admin := newIntegrationAdmin(t, brokers)
	const partitions int32 = 1
	topic := createIntegrationTopic(t, admin, "unfinished", partitions)

	producerCfg := kafkabus.DefaultProducerConfig()
	producerCfg.Brokers = brokers
	producer, err := kafkabus.NewProducer(producerCfg)
	if err != nil {
		t.Fatalf("NewProducer() error = %v", err)
	}
	t.Cleanup(func() {
		if err := producer.Close(); err != nil {
			t.Errorf("producer.Close() error = %v", err)
		}
	})

	const total = 3
	messages := make([]kafkabus.Message, 0, total)
	for i := range total {
		messages = append(messages, kafkabus.Message{
			Topic: topic,
			Key:   []byte(fmt.Sprintf("key-%d", i)),
			Value: []byte(fmt.Sprintf("value-%d", i)),
		})
	}
	results, err := producer.ProduceBatch(t.Context(), messages)
	if err != nil {
		t.Fatalf("ProduceBatch() error = %v", err)
	}
	for i, result := range results {
		if result.Error != nil {
			t.Fatalf("results[%d].Error = %v", i, result.Error)
		}
	}

	groupID := uniqueIntegrationName("group-unfinished")
	cfg := newIntegrationConsumerConfig(brokers, groupID, topic)
	cfg.BatchSize = total
	cfg.BatchFlushTimeout = 100 * time.Millisecond

	started := make(chan struct{}, 1)
	stuckConsumer, err := kafkabus.NewConsumer(cfg, kafkabus.HandlerFunc(func(ctx context.Context, _ []kafkabus.Message) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}))
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	cleanupConsumer(t, stuckConsumer)
	if err := stuckConsumer.Start(t.Context()); err != nil {
		t.Fatalf("consumer.Start() error = %v", err)
	}
	select {
	case <-started:
	case <-time.After(30 * time.Second):
		t.Fatal("handler did not start")
	}

	stopCtx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	err = stuckConsumer.Stop(stopCtx)
	cancel()
	if err != nil {
		t.Fatalf("consumer.Stop() error = %v", err)
	}
	if got, err := fetchCommittedTotal(admin, groupID, topic, partitions); err != nil {
		t.Fatalf("fetchCommittedTotal() error = %v", err)
	} else if got != 0 {
		t.Fatalf("committed offsets = %d, want 0 after canceled batch", got)
	}

	received := make(chan kafkabus.Message, total)
	consumer, err := kafkabus.NewConsumer(cfg, kafkabus.HandlerFunc(func(ctx context.Context, msgs []kafkabus.Message) error {
		for i := range msgs {
			select {
			case received <- msgs[i]:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}))
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	cleanupConsumer(t, consumer)
	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("consumer.Start() error = %v", err)
	}

	seen := make(map[string]struct{}, total)
	timeout := time.After(30 * time.Second)
	for len(seen) < total {
		select {
		case msg := <-received:
			seen[string(msg.Value)] = struct{}{}
		case <-timeout:
			t.Fatalf("received %d/%d messages after restart", len(seen), total)
		}
	}
	waitForCommitted(t, admin, groupID, topic, partitions, int64(total))
}

func TestIntegrationConsumerRebalance(t *testing.T) {
	brokers := integrationBrokers(t)
	admin := newIntegrationAdmin(t, brokers)
	const partitions int32 = 2
	topic := createIntegrationTopic(t, admin, "rebalance", partitions)

	producerCfg := kafkabus.DefaultProducerConfig()
	producerCfg.Brokers = brokers
	producer, err := kafkabus.NewProducer(producerCfg)
	if err != nil {
		t.Fatalf("NewProducer() error = %v", err)
	}
	t.Cleanup(func() {
		if err := producer.Close(); err != nil {
			t.Errorf("producer.Close() error = %v", err)
		}
	})

	produce := func(prefix string, count int) {
		t.Helper()
		messages := make([]kafkabus.Message, 0, count)
		for i := range count {
			messages = append(messages, kafkabus.Message{
				Topic: topic,
				Key:   []byte(fmt.Sprintf("%s-key-%d", prefix, i)),
				Value: []byte(fmt.Sprintf("%s-%d", prefix, i)),
			})
		}
		results, err := producer.ProduceBatch(t.Context(), messages)
		if err != nil {
			t.Fatalf("ProduceBatch(%s) error = %v", prefix, err)
		}
		for i, result := range results {
			if result.Error != nil {
				t.Fatalf("results[%d].Error = %v", i, result.Error)
			}
		}
	}

	var mu sync.Mutex
	seen := make(map[string]struct{})
	seenCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(seen)
	}
	handler := kafkabus.HandlerFunc(func(_ context.Context, messages []kafkabus.Message) error {
		mu.Lock()
		defer mu.Unlock()
		for _, msg := range messages {
			seen[string(msg.Value)] = struct{}{}
		}
		return nil
	})

	groupID := uniqueIntegrationName("group-rebalance")
	cfg := newIntegrationConsumerConfig(brokers, groupID, topic)
	cfg.BatchSize = 5
	cfg.BatchFlushTimeout = 50 * time.Millisecond

	observer1 := &sessionObserver{}
	consumer1, err := kafkabus.NewConsumer(cfg, handler, kafkabus.WithObserver(observer1))
	if err != nil {
		t.Fatalf("NewConsumer(1) error = %v", err)
	}
	cleanupConsumer(t, consumer1)
	if err := consumer1.Start(t.Context()); err != nil {
		t.Fatalf("consumer1.Start() error = %v", err)
	}

	produce("a", 10)
	waitForCondition(t, "consumer1 did not process first batch", func() bool {
		return seenCount() == 10
	})
	waitForCommitted(t, admin, groupID, topic, partitions, 10)

	observer2 := &sessionObserver{}
	consumer2, err := kafkabus.NewConsumer(cfg, handler, kafkabus.WithObserver(observer2))
	if err != nil {
		t.Fatalf("NewConsumer(2) error = %v", err)
	}
	cleanupConsumer(t, consumer2)
	if err := consumer2.Start(t.Context()); err != nil {
		t.Fatalf("consumer2.Start() error = %v", err)
	}
	waitForCondition(t, "consumer2 did not join consumer group", func() bool {
		return observer2.lastPartitions() > 0
	})

	produce("b", 10)
	waitForCondition(t, "messages were not processed by consumer group", func() bool {
		return seenCount() == 20
	})
	waitForCommitted(t, admin, groupID, topic, partitions, 20)

	stopCtx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	err = consumer1.Stop(stopCtx)
	cancel()
	if err != nil {
		t.Fatalf("consumer1.Stop() error = %v", err)
	}
	waitForCondition(t, "remaining consumer did not take over all partitions", func() bool {
		return observer2.lastPartitions() == int(partitions)
	})

	produce("c", 10)
	waitForCondition(t, "messages were not processed after rebalance", func() bool {
		return seenCount() == 30
	})
	waitForCommitted(t, admin, groupID, topic, partitions, 30)
}

func integrationBrokers(t *testing.T) []string {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
	if raw == "" {
		t.Fatal("KAFKA_BROKERS is not set")
	}
	parts := strings.Split(raw, ",")
	brokers := make([]string, 0, len(parts))
	for _, part := range parts {
		if broker := strings.TrimSpace(part); broker != "" {
			brokers = append(brokers, broker)
		}
	}
	if len(brokers) == 0 {
		t.Fatal("KAFKA_BROKERS has no valid addresses")
	}
	return brokers
}

func integrationReplicationFactor(t *testing.T) int16 {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv("KAFKA_REPLICATION_FACTOR"))
	if raw == "" {
		return 1
	}
	value, err := strconv.ParseInt(raw, 10, 16)
	if err != nil || value <= 0 {
		t.Fatalf("invalid KAFKA_REPLICATION_FACTOR %q", raw)
	}
	return int16(value)
}

func newIntegrationAdmin(t *testing.T, brokers []string) sarama.ClusterAdmin {
	t.Helper()
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_1_0_0
	cfg.Net.DialTimeout = 5 * time.Second
	cfg.Net.ReadTimeout = 10 * time.Second
	cfg.Net.WriteTimeout = 10 * time.Second
	admin, err := sarama.NewClusterAdmin(brokers, cfg)
	if err != nil {
		t.Fatalf("NewClusterAdmin() error = %v", err)
	}
	t.Cleanup(func() {
		if err := admin.Close(); err != nil {
			t.Errorf("admin.Close() error = %v", err)
		}
	})
	return admin
}

func createIntegrationTopic(t *testing.T, admin sarama.ClusterAdmin, prefix string, partitions int32) string {
	t.Helper()
	topic := uniqueIntegrationName("topic-" + prefix)
	err := admin.CreateTopic(topic, &sarama.TopicDetail{
		NumPartitions:     partitions,
		ReplicationFactor: integrationReplicationFactor(t),
	}, false)
	if err != nil {
		t.Fatalf("CreateTopic(%s) error = %v", topic, err)
	}
	t.Cleanup(func() {
		if err := admin.DeleteTopic(topic); err != nil && !errors.Is(err, sarama.ErrUnknownTopicOrPartition) {
			t.Errorf("DeleteTopic(%s) error = %v", topic, err)
		}
	})
	return topic
}

func uniqueIntegrationName(prefix string) string {
	return fmt.Sprintf("kafkabus-it-%s-%d", prefix, time.Now().UnixNano())
}

func newIntegrationConsumerConfig(brokers []string, groupID, topic string) kafkabus.ConsumerConfig {
	cfg := kafkabus.DefaultConsumerConfig()
	cfg.Brokers = brokers
	cfg.GroupID = groupID
	cfg.Topics = []string{topic}
	cfg.AutoOffsetReset = kafkabus.OffsetEarliest
	cfg.BatchSize = 5
	cfg.BatchFlushTimeout = 50 * time.Millisecond
	cfg.BatchProcessingTimeout = 10 * time.Second
	cfg.SessionTimeout = 6 * time.Second
	cfg.RetryBackoff = 100 * time.Millisecond
	cfg.MaxRetryBackoff = time.Second
	cfg.Net = kafkabus.NetConfig{
		DialTimeout:  5 * time.Second,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		KeepAlive:    30 * time.Second,
	}
	return cfg
}

func cleanupConsumer(t *testing.T, consumer *kafkabus.Consumer) {
	t.Helper()
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := consumer.Stop(stopCtx); err != nil {
			t.Errorf("consumer.Stop() error = %v", err)
		}
	})
}

func fetchCommittedTotal(
	admin sarama.ClusterAdmin,
	groupID, topic string,
	partitions int32,
) (int64, error) {
	parts := make([]int32, 0, partitions)
	for partition := range partitions {
		parts = append(parts, partition)
	}
	resp, err := admin.ListConsumerGroupOffsets(groupID, map[string][]int32{topic: parts})
	if err != nil {
		return 0, err
	}
	if resp.Err != sarama.ErrNoError {
		return 0, fmt.Errorf("offset fetch error: %w", resp.Err)
	}
	var total int64
	for _, partition := range parts {
		block := resp.Blocks[topic][partition]
		if block == nil {
			continue
		}
		if block.Err != sarama.ErrNoError {
			return 0, fmt.Errorf("offset fetch %s/%d error: %w", topic, partition, block.Err)
		}
		if block.Offset > 0 {
			total += block.Offset
		}
	}
	return total, nil
}

func waitForCommitted(
	t *testing.T,
	admin sarama.ClusterAdmin,
	groupID, topic string,
	partitions int32,
	want int64,
) {
	t.Helper()

	const timeout = 30 * time.Second
	var last int64
	var lastErr error
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		total, err := fetchCommittedTotal(admin, groupID, topic, partitions)
		if err == nil {
			last = total
			lastErr = nil
			if total == want {
				return
			}
		} else {
			lastErr = err
		}
		time.Sleep(50 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("committed offsets did not reach %d: last value %d, last error %v", want, last, lastErr)
	}
	t.Fatalf("committed offsets = %d, want %d", last, want)
}

func waitForCondition(t *testing.T, message string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal(message)
}

type sessionObserver struct {
	kafkabus.NopObserver

	mu       sync.Mutex
	sessions []int
	lags     map[string]int64
}

func (o *sessionObserver) StartSession(_ context.Context, info kafkabus.SessionInfo) {
	total := 0
	for _, partitions := range info.Claims {
		total += len(partitions)
	}
	o.mu.Lock()
	o.sessions = append(o.sessions, total)
	o.mu.Unlock()
}

func (o *sessionObserver) PartitionLag(_ context.Context, info kafkabus.PartitionLagInfo) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.lags == nil {
		o.lags = make(map[string]int64)
	}
	o.lags[fmt.Sprintf("%s/%d", info.Topic, info.Partition)] = info.Lag
}

func (o *sessionObserver) lastPartitions() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.sessions) == 0 {
		return 0
	}
	return o.sessions[len(o.sessions)-1]
}

func (o *sessionObserver) observedPartitions() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.lags)
}

func (o *sessionObserver) totalLag() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	var total int64
	for _, lag := range o.lags {
		total += lag
	}
	return total
}
