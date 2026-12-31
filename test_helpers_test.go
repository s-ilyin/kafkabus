package kafkabus

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

type fakeConsumerGroup struct {
	mu           sync.Mutex
	consume      func(context.Context, []string, sarama.ConsumerGroupHandler) error
	closeErr     error
	closeCalls   int
	closeResult  error
	closeStarted chan struct{}
	closeBlock   <-chan struct{}
	closed       chan struct{}
	closeOnce    sync.Once
}

var _ sarama.ConsumerGroup = (*fakeConsumerGroup)(nil)

func newFakeConsumerGroup() *fakeConsumerGroup {
	return &fakeConsumerGroup{closed: make(chan struct{})}
}

func (g *fakeConsumerGroup) Consume(
	ctx context.Context,
	topics []string,
	handler sarama.ConsumerGroupHandler,
) error {
	g.mu.Lock()
	consume := g.consume
	g.mu.Unlock()
	if consume != nil {
		return consume(ctx, topics, handler)
	}
	<-ctx.Done()
	return ctx.Err()
}

func (*fakeConsumerGroup) Errors() <-chan error {
	return nil
}

func (g *fakeConsumerGroup) Close() error {
	g.closeOnce.Do(func() {
		g.mu.Lock()
		g.closeCalls++
		started := g.closeStarted
		block := g.closeBlock
		closeErr := g.closeErr
		g.mu.Unlock()
		if started != nil {
			close(started)
		}
		if block != nil {
			<-block
		}
		if g.closed != nil {
			close(g.closed)
		}
		g.mu.Lock()
		g.closeResult = closeErr
		g.mu.Unlock()
	})
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closeResult
}

func (*fakeConsumerGroup) Pause(map[string][]int32) {}

func (*fakeConsumerGroup) Resume(map[string][]int32) {}

func (*fakeConsumerGroup) PauseAll() {}

func (*fakeConsumerGroup) ResumeAll() {}

func (g *fakeConsumerGroup) setConsume(
	fn func(context.Context, []string, sarama.ConsumerGroupHandler) error,
) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.consume = fn
}

func (g *fakeConsumerGroup) calls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closeCalls
}

func (g *fakeConsumerGroup) setCloseBlock(started chan struct{}, block <-chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closeStarted = started
	g.closeBlock = block
}

func waitFor(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal(message)
}

type fakeSession struct {
	ctx        context.Context
	claims     map[string][]int32
	mu         sync.Mutex
	marked     []*sarama.ConsumerMessage
	metadata   []string
	commitCall int
}

var _ sarama.ConsumerGroupSession = (*fakeSession)(nil)

func newFakeSession(ctx context.Context) *fakeSession {
	return &fakeSession{ctx: ctx}
}

func (s *fakeSession) Claims() map[string][]int32 {
	return s.claims
}

func (*fakeSession) MemberID() string {
	return "member-1"
}

func (*fakeSession) GenerationID() int32 {
	return 1
}

func (*fakeSession) MarkOffset(string, int32, int64, string) {}

func (s *fakeSession) Commit() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commitCall++
}

func (*fakeSession) ResetOffset(string, int32, int64, string) {}

func (s *fakeSession) MarkMessage(msg *sarama.ConsumerMessage, metadata string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marked = append(s.marked, msg)
	s.metadata = append(s.metadata, metadata)
}

func (s *fakeSession) Context() context.Context {
	if s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

func (s *fakeSession) markedMessages() []*sarama.ConsumerMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*sarama.ConsumerMessage(nil), s.marked...)
}

func (s *fakeSession) commits() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitCall
}

type fakeClaim struct {
	topic         string
	partition     int32
	initialOffset int64
	highWaterMark int64
	messages      <-chan *sarama.ConsumerMessage
}

var _ sarama.ConsumerGroupClaim = (*fakeClaim)(nil)

func (c *fakeClaim) Topic() string {
	if c.topic == "" {
		return "topic-1"
	}
	return c.topic
}

func (c *fakeClaim) Partition() int32 {
	return c.partition
}

func (c *fakeClaim) InitialOffset() int64 {
	return c.initialOffset
}

func (c *fakeClaim) HighWaterMarkOffset() int64 {
	return c.highWaterMark
}

func (c *fakeClaim) Messages() <-chan *sarama.ConsumerMessage {
	return c.messages
}

type fakeSyncProducer struct {
	mu         sync.Mutex
	send       func([]*sarama.ProducerMessage) error
	closeErr   error
	closeCalls int
	sent       [][]*sarama.ProducerMessage
}

var _ syncProducer = (*fakeSyncProducer)(nil)

func (p *fakeSyncProducer) SendMessages(messages []*sarama.ProducerMessage) error {
	p.mu.Lock()
	p.sent = append(p.sent, append([]*sarama.ProducerMessage(nil), messages...))
	send := p.send
	p.mu.Unlock()
	if send != nil {
		return send(messages)
	}
	return nil
}

func (p *fakeSyncProducer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closeCalls++
	return p.closeErr
}

func (p *fakeSyncProducer) sentBatches() [][]*sarama.ProducerMessage {
	p.mu.Lock()
	defer p.mu.Unlock()
	result := make([][]*sarama.ProducerMessage, len(p.sent))
	for i := range p.sent {
		result[i] = append([]*sarama.ProducerMessage(nil), p.sent[i]...)
	}
	return result
}

func (p *fakeSyncProducer) closeCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closeCalls
}

type recordingObserver struct {
	NopObserver

	mu             sync.Mutex
	started        []ConsumerInfo
	stopped        []ConsumerInfo
	sessions       []SessionInfo
	endedSessions  []SessionInfo
	batches        []BatchInfo
	batchResults   []BatchResult
	consumerErrors []ErrorInfo
	lags           []PartitionLagInfo
	produces       []ProduceInfo
	produceResults []ProduceOutcome
}

func (o *recordingObserver) StartConsumer(_ context.Context, info ConsumerInfo) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.started = append(o.started, info)
}

func (o *recordingObserver) StopConsumer(_ context.Context, info ConsumerInfo) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stopped = append(o.stopped, info)
}

func (o *recordingObserver) StartSession(_ context.Context, info SessionInfo) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.sessions = append(o.sessions, info)
}

func (o *recordingObserver) EndSession(_ context.Context, info SessionInfo) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.endedSessions = append(o.endedSessions, info)
}

func (o *recordingObserver) StartBatch(ctx context.Context, info BatchInfo) (context.Context, func(BatchResult)) {
	o.mu.Lock()
	o.batches = append(o.batches, info)
	o.mu.Unlock()
	return ctx, func(result BatchResult) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.batchResults = append(o.batchResults, result)
	}
}

func (o *recordingObserver) ConsumerError(_ context.Context, info ErrorInfo) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.consumerErrors = append(o.consumerErrors, info)
}

func (o *recordingObserver) PartitionLag(_ context.Context, info PartitionLagInfo) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.lags = append(o.lags, info)
}

func (o *recordingObserver) StartProduce(ctx context.Context, info ProduceInfo) (context.Context, func(ProduceOutcome)) {
	o.mu.Lock()
	o.produces = append(o.produces, info)
	o.mu.Unlock()
	return ctx, func(outcome ProduceOutcome) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.produceResults = append(o.produceResults, outcome)
	}
}

//nolint:gocritic // Тестовый helper принимает конфигурацию по значению для краткости вызовов.
func newTestConsumer(
	t *testing.T,
	cfg ConsumerConfig,
	handler Handler,
	group *fakeConsumerGroup,
	opts ...Option,
) *Consumer {
	t.Helper()
	if len(cfg.Brokers) == 0 {
		cfg.Brokers = []string{"broker:9092"}
	}
	if cfg.GroupID == "" {
		cfg.GroupID = "group-1"
	}
	if len(cfg.Topics) == 0 {
		cfg.Topics = []string{"topic-1"}
	}
	consumer, err := NewConsumer(cfg, handler, opts...)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	consumer.newGroup = func() (sarama.ConsumerGroup, error) {
		return group, nil
	}
	return consumer
}

func defaultTestConsumerConfig() ConsumerConfig {
	cfg := DefaultConsumerConfig()
	cfg.Brokers = []string{"broker:9092"}
	cfg.GroupID = "group-1"
	cfg.Topics = []string{"topic-1"}
	cfg.RetryBackoff = time.Millisecond
	cfg.MaxRetryBackoff = 2 * time.Millisecond
	return cfg
}
