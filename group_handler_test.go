package kafkabus

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

//nolint:gocritic // Тестовый helper принимает конфигурацию по значению для краткости вызовов.
func newTestGroupHandler(cfg ConsumerConfig, handler Handler, observer Observer) *groupHandler {
	if observer == nil {
		observer = NopObserver{}
	}
	return &groupHandler{
		cfg:      cfg,
		handler:  handler,
		observer: newObserverRuntime(observer, nil),
	}
}

func TestBatchHandlerBatchesBySizeAndCommits(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 2
	cfg.BatchFlushTimeout = time.Hour
	cfg.BatchProcessingTimeout = time.Second

	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	raw := []*sarama.ConsumerMessage{
		{
			Topic:     "topic-1",
			Partition: 2,
			Offset:    10,
			Key:       []byte("k1"),
			Value:     []byte("v1"),
			Timestamp: now,
			Headers: []*sarama.RecordHeader{
				{Key: []byte("duplicate"), Value: []byte("first")},
				{Key: []byte("duplicate"), Value: []byte("second")},
			},
		},
		{Topic: "topic-1", Partition: 2, Offset: 11, Value: []byte("v2")},
		{Topic: "topic-1", Partition: 2, Offset: 12, Value: []byte("tail")},
	}

	var (
		calls   int
		got     []Message
		handled = make(chan struct{}, 1)
	)
	handler := HandlerFunc(func(_ context.Context, messages []Message) error {
		calls++
		for _, msg := range messages {
			headers := make([]Header, len(msg.Headers))
			for i, header := range msg.Headers {
				headers[i] = Header{Key: header.Key, Value: bytes.Clone(header.Value)}
			}
			got = append(got, Message{
				Topic:     msg.Topic,
				Key:       bytes.Clone(msg.Key),
				Value:     bytes.Clone(msg.Value),
				Headers:   headers,
				Timestamp: msg.Timestamp,
				Partition: msg.Partition,
				Offset:    msg.Offset,
			})
		}
		// Изменение полученных данных не должно менять исходные сообщения Sarama.
		messages[0].Key[0] = 'X'
		messages[0].Value[0] = 'Y'
		messages[0].Headers[0].Value[0] = 'Z'
		if len(messages) == 2 {
			handled <- struct{}{}
		}
		return nil
	})
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, handler, observer)

	ch := make(chan *sarama.ConsumerMessage, len(raw))
	for _, msg := range raw {
		ch <- msg
	}
	close(ch)
	session := newFakeSession(t.Context())
	claim := &fakeClaim{topic: "topic-1", partition: 2, messages: ch}

	if err := h.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim() error = %v", err)
	}
	select {
	case <-handled:
	default:
		t.Fatal("handler was not called")
	}

	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1 (tail batch must not be processed)", calls)
	}
	if len(got) != 2 {
		t.Fatalf("len(messages) = %d, want 2", len(got))
	}
	if got[0].Topic != "topic-1" || got[0].Partition != 2 || got[0].Offset != 10 {
		t.Fatalf("messages[0] metadata = %+v", got[0])
	}
	if string(got[0].Key) != "k1" || string(got[0].Value) != "v1" {
		t.Fatalf("messages[0] key/value = %q/%q", got[0].Key, got[0].Value)
	}
	if !got[0].Timestamp.Equal(now) {
		t.Fatalf("messages[0] timestamp = %v, want %v", got[0].Timestamp, now)
	}
	if len(got[0].Headers) != 2 ||
		got[0].Headers[0].Key != "duplicate" || string(got[0].Headers[0].Value) != "first" ||
		got[0].Headers[1].Key != "duplicate" || string(got[0].Headers[1].Value) != "second" {
		t.Fatalf("messages[0] headers = %+v", got[0].Headers)
	}
	if got[1].Offset != 11 || string(got[1].Value) != "v2" {
		t.Fatalf("messages[1] = %+v", got[1])
	}

	// Мутация в handler не должна затрагивать исходные сообщения.
	if string(raw[0].Key) != "k1" || string(raw[0].Value) != "v1" {
		t.Fatalf("raw message mutated: key=%q value=%q", raw[0].Key, raw[0].Value)
	}
	if !bytes.Equal(raw[0].Headers[0].Value, []byte("first")) {
		t.Fatalf("raw header mutated: %q", raw[0].Headers[0].Value)
	}

	marked := session.markedMessages()
	if len(marked) != 2 || marked[0].Offset != 10 || marked[1].Offset != 11 {
		t.Fatalf("marked messages = %+v", marked)
	}
	if session.commits() != 1 {
		t.Fatalf("Commit calls = %d, want 1", session.commits())
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.batches) != 1 {
		t.Fatalf("StartBatch calls = %+v", observer.batches)
	}
	info := observer.batches[0]
	if info.GroupID != cfg.GroupID || info.Topic != "topic-1" || info.Partition != 2 ||
		info.FirstOffset != 10 || info.LastOffset != 11 || info.Count != 2 || info.Attempt != 1 {
		t.Fatalf("BatchInfo = %+v", info)
	}
	if len(observer.batchResults) != 1 {
		t.Fatalf("finish calls = %+v", observer.batchResults)
	}
	if observer.batchResults[0].Err != nil || !observer.batchResults[0].Committed {
		t.Fatalf("BatchResult = %+v", observer.batchResults[0])
	}
}

func TestBatchHandlerSessionObserver(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), observer)

	session := newFakeSession(t.Context())
	session.claims = map[string][]int32{
		"topic-1": {0, 2},
		"topic-2": {1},
	}
	if err := h.Setup(session); err != nil {
		t.Fatalf("Setup() error = %v", err)
	}
	// Изменение claims после Setup не должно менять данные в observer.
	session.claims["topic-1"][0] = 99
	session.claims["topic-3"] = []int32{3}

	time.Sleep(time.Millisecond)
	if err := h.Cleanup(session); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.sessions) != 1 {
		t.Fatalf("StartSession calls = %d, want 1", len(observer.sessions))
	}
	startInfo := observer.sessions[0]
	if startInfo.GroupID != cfg.GroupID || startInfo.Duration != 0 {
		t.Fatalf("StartSession info = %+v", startInfo)
	}
	if !reflect.DeepEqual(startInfo.Claims, map[string][]int32{
		"topic-1": {0, 2},
		"topic-2": {1},
	}) {
		t.Fatalf("StartSession claims = %+v", startInfo.Claims)
	}

	if len(observer.endedSessions) != 1 {
		t.Fatalf("EndSession calls = %d, want 1", len(observer.endedSessions))
	}
	endInfo := observer.endedSessions[0]
	if endInfo.GroupID != cfg.GroupID || endInfo.Duration <= 0 {
		t.Fatalf("EndSession info = %+v", endInfo)
	}
	if !reflect.DeepEqual(endInfo.Claims, startInfo.Claims) {
		t.Fatalf("EndSession claims = %+v, want %+v", endInfo.Claims, startInfo.Claims)
	}
}

func TestBatchHandlerFlushesByTimeout(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 10
	cfg.BatchFlushTimeout = 10 * time.Millisecond
	cfg.BatchProcessingTimeout = time.Second

	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), observer)

	ch := make(chan *sarama.ConsumerMessage, 1)
	ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 0, Offset: 7}
	sessionCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	session := newFakeSession(sessionCtx)
	claim := &fakeClaim{topic: "topic-1", partition: 0, messages: ch}

	done := make(chan error, 1)
	go func() {
		done <- h.ConsumeClaim(session, claim)
	}()

	waitFor(t, time.Second, func() bool {
		return session.commits() == 1
	}, "batch was not flushed by timeout")
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ConsumeClaim() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ConsumeClaim did not return after session cancel")
	}
	marked := session.markedMessages()
	if len(marked) != 1 || marked[0].Offset != 7 {
		t.Fatalf("marked messages = %+v", marked)
	}
}

func TestBatchHandlerRetriesHandlerErrorUntilSuccess(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 1
	cfg.BatchFlushTimeout = time.Hour
	cfg.BatchProcessingTimeout = time.Second
	cfg.RetryBackoff = time.Millisecond
	cfg.MaxRetryBackoff = 2 * time.Millisecond

	handlerErr := errors.New("handler failed")
	var calls atomic.Int32
	handler := HandlerFunc(func(context.Context, []Message) error {
		if calls.Add(1) == 1 {
			return handlerErr
		}
		return nil
	})
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, handler, observer)

	ch := make(chan *sarama.ConsumerMessage, 1)
	ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 0, Offset: 1}
	close(ch)
	session := newFakeSession(t.Context())
	claim := &fakeClaim{topic: "topic-1", partition: 0, messages: ch}

	if err := h.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim() error = %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2", calls.Load())
	}
	if session.commits() != 1 {
		t.Fatalf("Commit calls = %d, want 1", session.commits())
	}
	if marked := session.markedMessages(); len(marked) != 1 || marked[0].Offset != 1 {
		t.Fatalf("marked messages = %+v", marked)
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.batches) != 2 {
		t.Fatalf("StartBatch calls = %d, want 2", len(observer.batches))
	}
	if observer.batches[0].Attempt != 1 || observer.batches[1].Attempt != 2 {
		t.Fatalf("BatchInfo attempts = %+v", observer.batches)
	}
	if observer.batches[0].FirstOffset != 1 || observer.batches[0].LastOffset != 1 {
		t.Fatalf("BatchInfo offsets = %+v", observer.batches[0])
	}
	if len(observer.batchResults) != 2 {
		t.Fatalf("finish calls = %d, want 2", len(observer.batchResults))
	}
	if !errors.Is(observer.batchResults[0].Err, handlerErr) || observer.batchResults[0].Committed {
		t.Fatalf("first BatchResult = %+v", observer.batchResults[0])
	}
	if observer.batchResults[1].Err != nil || !observer.batchResults[1].Committed {
		t.Fatalf("second BatchResult = %+v", observer.batchResults[1])
	}
}

func TestBatchHandlerRetriesPanic(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 1
	cfg.BatchFlushTimeout = time.Hour
	cfg.BatchProcessingTimeout = time.Second
	cfg.RetryBackoff = time.Millisecond
	cfg.MaxRetryBackoff = 2 * time.Millisecond

	var calls atomic.Int32
	handler := HandlerFunc(func(context.Context, []Message) error {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		return nil
	})
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, handler, observer)

	ch := make(chan *sarama.ConsumerMessage, 1)
	ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 0, Offset: 5}
	close(ch)
	session := newFakeSession(t.Context())
	claim := &fakeClaim{topic: "topic-1", partition: 0, messages: ch}

	if err := h.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim() error = %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2", calls.Load())
	}
	if session.commits() != 1 {
		t.Fatalf("Commit calls = %d, want 1", session.commits())
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.batchResults) != 2 {
		t.Fatalf("finish calls = %d, want 2", len(observer.batchResults))
	}
	var panicErr *PanicError
	if !errors.As(observer.batchResults[0].Err, &panicErr) {
		t.Fatalf("first BatchResult.Err = %v, want *PanicError", observer.batchResults[0].Err)
	}
	if panicErr.Value != "boom" {
		t.Fatalf("PanicError.Value = %v, want boom", panicErr.Value)
	}
	if len(panicErr.Stack) == 0 {
		t.Fatal("PanicError.Stack is empty")
	}
	if observer.batchResults[0].Committed {
		t.Fatalf("first BatchResult = %+v, want not committed", observer.batchResults[0])
	}
	if observer.batchResults[1].Err != nil || !observer.batchResults[1].Committed {
		t.Fatalf("second BatchResult = %+v", observer.batchResults[1])
	}
}

func TestBatchHandlerStopsRetryOnSessionCancel(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 1
	cfg.BatchFlushTimeout = time.Hour
	cfg.BatchProcessingTimeout = time.Second
	cfg.RetryBackoff = 5 * time.Millisecond
	cfg.MaxRetryBackoff = 10 * time.Millisecond

	handlerErr := errors.New("handler failed")
	var calls atomic.Int32
	called := make(chan struct{}, 1)
	handler := HandlerFunc(func(context.Context, []Message) error {
		calls.Add(1)
		select {
		case called <- struct{}{}:
		default:
		}
		return handlerErr
	})
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, handler, observer)

	ch := make(chan *sarama.ConsumerMessage, 1)
	ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 0, Offset: 1}
	sessionCtx, cancel := context.WithCancel(t.Context())
	session := newFakeSession(sessionCtx)
	claim := &fakeClaim{topic: "topic-1", partition: 0, messages: ch}

	done := make(chan error, 1)
	go func() {
		done <- h.ConsumeClaim(session, claim)
	}()

	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("handler was not called")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ConsumeClaim() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ConsumeClaim did not return after session cancel")
	}
	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want 1", calls.Load())
	}
	if session.commits() != 0 {
		t.Fatalf("Commit calls = %d, want 0", session.commits())
	}
	if marked := session.markedMessages(); len(marked) != 0 {
		t.Fatalf("marked messages = %+v, want none", marked)
	}
}

func TestBatchHandlerDoesNotCommitWhenSessionCanceledDuringHandler(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 1
	cfg.BatchFlushTimeout = time.Hour
	cfg.BatchProcessingTimeout = time.Second

	started := make(chan struct{})
	release := make(chan struct{})
	handler := HandlerFunc(func(context.Context, []Message) error {
		close(started)
		<-release
		return nil
	})
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, handler, observer)

	ch := make(chan *sarama.ConsumerMessage, 1)
	ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 0, Offset: 1}
	sessionCtx, cancel := context.WithCancel(t.Context())
	session := newFakeSession(sessionCtx)
	claim := &fakeClaim{topic: "topic-1", partition: 0, messages: ch}

	done := make(chan error, 1)
	go func() {
		done <- h.ConsumeClaim(session, claim)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("handler was not started")
	}

	cancel()
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ConsumeClaim() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ConsumeClaim did not return")
	}
	if session.commits() != 0 {
		t.Fatalf("Commit calls = %d, want 0", session.commits())
	}
	if marked := session.markedMessages(); len(marked) != 0 {
		t.Fatalf("marked messages = %+v, want none", marked)
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.batchResults) != 1 {
		t.Fatalf("finish calls = %d, want 1", len(observer.batchResults))
	}
	if !errors.Is(observer.batchResults[0].Err, context.Canceled) || observer.batchResults[0].Committed {
		t.Fatalf("BatchResult = %+v, want canceled and not committed", observer.batchResults[0])
	}
}

func TestBatchHandlerRetriesAfterProcessingTimeout(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 1
	cfg.BatchFlushTimeout = time.Hour
	cfg.BatchProcessingTimeout = 10 * time.Millisecond
	cfg.RetryBackoff = time.Millisecond
	cfg.MaxRetryBackoff = 2 * time.Millisecond

	var calls atomic.Int32
	handler := HandlerFunc(func(ctx context.Context, _ []Message) error {
		if calls.Add(1) == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, handler, observer)

	ch := make(chan *sarama.ConsumerMessage, 1)
	ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 0, Offset: 1}
	close(ch)
	session := newFakeSession(t.Context())
	claim := &fakeClaim{topic: "topic-1", partition: 0, messages: ch}

	if err := h.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim() error = %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2", calls.Load())
	}
	if session.commits() != 1 {
		t.Fatalf("Commit calls = %d, want 1", session.commits())
	}
	if marked := session.markedMessages(); len(marked) != 1 {
		t.Fatalf("marked messages = %d, want 1", len(marked))
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.batchResults) != 2 {
		t.Fatalf("finish calls = %d, want 2", len(observer.batchResults))
	}
	if !errors.Is(observer.batchResults[0].Err, context.DeadlineExceeded) {
		t.Fatalf("first BatchResult.Err = %v, want DeadlineExceeded", observer.batchResults[0].Err)
	}
	if observer.batchResults[1].Err != nil || !observer.batchResults[1].Committed {
		t.Fatalf("second BatchResult = %+v", observer.batchResults[1])
	}
}

func TestBatchHandlerDoesNotCommitAfterProcessingTimeout(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchProcessingTimeout = 5 * time.Millisecond
	observer := &recordingObserver{}
	// Handler игнорирует ctx и возвращает nil уже после таймаута:
	// результат неоднозначен, коммитить батч нельзя.
	h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
		time.Sleep(20 * time.Millisecond)
		return nil
	}), observer)

	session := newFakeSession(t.Context())
	raw := []*sarama.ConsumerMessage{{Topic: "topic-1", Partition: 0, Offset: 1}}
	err := h.processBatch(session, raw, 1)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("processBatch() error = %v, want DeadlineExceeded", err)
	}
	if session.commits() != 0 {
		t.Fatalf("Commit calls = %d, want 0", session.commits())
	}
	if marked := session.markedMessages(); len(marked) != 0 {
		t.Fatalf("marked messages = %+v, want none", marked)
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.batchResults) != 1 {
		t.Fatalf("finish calls = %d, want 1", len(observer.batchResults))
	}
	if !errors.Is(observer.batchResults[0].Err, context.DeadlineExceeded) ||
		observer.batchResults[0].Committed {
		t.Fatalf("BatchResult = %+v, want DeadlineExceeded and not committed", observer.batchResults[0])
	}
}

func TestBatchHandlerReportsPartitionLag(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 2
	cfg.BatchFlushTimeout = time.Hour
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), observer)

	ch := make(chan *sarama.ConsumerMessage, 4)
	for offset := range int64(4) {
		ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 2, Offset: offset}
	}
	close(ch)
	session := newFakeSession(t.Context())
	claim := &fakeClaim{
		topic:         "topic-1",
		partition:     2,
		initialOffset: 0,
		highWaterMark: 10,
		messages:      ch,
	}

	if err := h.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim() error = %v", err)
	}

	observer.mu.Lock()
	got := append([]PartitionLagInfo(nil), observer.lags...)
	observer.mu.Unlock()
	want := []PartitionLagInfo{
		{GroupID: "group-1", Topic: "topic-1", Partition: 2, NextOffset: 0, HighWaterMark: 10, Lag: 10},
		{GroupID: "group-1", Topic: "topic-1", Partition: 2, NextOffset: 0, HighWaterMark: 10, Lag: 10},
		{GroupID: "group-1", Topic: "topic-1", Partition: 2, NextOffset: 2, HighWaterMark: 10, Lag: 8},
		{GroupID: "group-1", Topic: "topic-1", Partition: 2, NextOffset: 2, HighWaterMark: 10, Lag: 8},
		{GroupID: "group-1", Topic: "topic-1", Partition: 2, NextOffset: 4, HighWaterMark: 10, Lag: 6},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("lag observations = %+v, want %+v", got, want)
	}
}

func TestBatchHandlerPartitionLagEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("negative initial offset is skipped", func(t *testing.T) {
		t.Parallel()

		cfg := defaultTestConsumerConfig()
		observer := &recordingObserver{}
		h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
			return nil
		}), observer)
		ch := make(chan *sarama.ConsumerMessage)
		close(ch)
		claim := &fakeClaim{initialOffset: -1, highWaterMark: 5, messages: ch}

		if err := h.ConsumeClaim(newFakeSession(t.Context()), claim); err != nil {
			t.Fatalf("ConsumeClaim() error = %v", err)
		}
		observer.mu.Lock()
		defer observer.mu.Unlock()
		if len(observer.lags) != 0 {
			t.Fatalf("lag observations = %+v, want none", observer.lags)
		}
	})

	t.Run("lag is never negative", func(t *testing.T) {
		t.Parallel()

		cfg := defaultTestConsumerConfig()
		cfg.BatchSize = 1
		observer := &recordingObserver{}
		h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
			return nil
		}), observer)
		ch := make(chan *sarama.ConsumerMessage, 1)
		ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 0, Offset: 10}
		close(ch)
		claim := &fakeClaim{initialOffset: 10, highWaterMark: 5, messages: ch}

		if err := h.ConsumeClaim(newFakeSession(t.Context()), claim); err != nil {
			t.Fatalf("ConsumeClaim() error = %v", err)
		}
		observer.mu.Lock()
		defer observer.mu.Unlock()
		if len(observer.lags) != 3 {
			t.Fatalf("lag observations = %+v, want 3", observer.lags)
		}
		for i, lag := range observer.lags {
			if lag.NextOffset != 10 && lag.NextOffset != 11 {
				t.Fatalf("lag[%d].NextOffset = %d, want 10 or 11", i, lag.NextOffset)
			}
			if lag.HighWaterMark != 5 || lag.Lag != 0 {
				t.Fatalf("lag[%d] = %+v, want high watermark 5 and lag 0", i, lag)
			}
		}
	})
}

func TestBatchHandlerSkipsNilMessages(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 1
	cfg.BatchFlushTimeout = time.Hour
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
		return nil
	}), observer)

	ch := make(chan *sarama.ConsumerMessage, 2)
	ch <- nil
	ch <- &sarama.ConsumerMessage{
		Topic:     "topic-1",
		Partition: 0,
		Offset:    5,
		Value:     []byte("value"),
	}
	close(ch)
	session := newFakeSession(t.Context())
	claim := &fakeClaim{topic: "topic-1", partition: 0, messages: ch}

	if err := h.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim() error = %v", err)
	}
	if session.commits() != 1 {
		t.Fatalf("Commit calls = %d, want 1", session.commits())
	}
	if marked := session.markedMessages(); len(marked) != 1 || marked[0].Offset != 5 {
		t.Fatalf("marked messages = %+v, want offset 5", marked)
	}
}

func TestBatchHandlerIgnoresEmptyFlushTicks(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 1
	cfg.BatchFlushTimeout = 2 * time.Millisecond
	handled := make(chan struct{}, 1)
	h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
		handled <- struct{}{}
		return nil
	}), &recordingObserver{})

	ch := make(chan *sarama.ConsumerMessage, 1)
	session := newFakeSession(t.Context())
	claim := &fakeClaim{topic: "topic-1", partition: 0, messages: ch}
	done := make(chan error, 1)
	go func() {
		done <- h.ConsumeClaim(session, claim)
	}()

	// Даём таймеру несколько раз сработать на пустом батче.
	time.Sleep(20 * time.Millisecond)
	if session.commits() != 0 {
		t.Fatalf("Commit calls before message = %d, want 0", session.commits())
	}

	ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 0, Offset: 1}
	select {
	case <-handled:
	case <-time.After(time.Second):
		t.Fatal("handler was not called")
	}
	close(ch)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ConsumeClaim() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ConsumeClaim did not return")
	}
	if session.commits() != 1 {
		t.Fatalf("Commit calls = %d, want 1", session.commits())
	}
}

func TestBatchHandlerHandlerErrorAfterSessionCancel(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchProcessingTimeout = time.Second
	sessionCtx, cancel := context.WithCancel(t.Context())
	session := newFakeSession(sessionCtx)
	handlerErr := errors.New("handler failed")
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
		cancel()
		return handlerErr
	}), observer)

	raw := []*sarama.ConsumerMessage{{Topic: "topic-1", Partition: 0, Offset: 1}}
	if err := h.processBatch(session, raw, 1); err != nil {
		t.Fatalf("processBatch() error = %v, want nil after session cancel", err)
	}
	if session.commits() != 0 {
		t.Fatalf("Commit calls = %d, want 0", session.commits())
	}
	if marked := session.markedMessages(); len(marked) != 0 {
		t.Fatalf("marked messages = %+v, want none", marked)
	}

	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.batchResults) != 1 || !errors.Is(observer.batchResults[0].Err, handlerErr) {
		t.Fatalf("BatchResult = %+v, want handler error", observer.batchResults)
	}
}

func TestBatchHandlerProcessBatchRejectsCanceledSession(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	sessionCtx, cancel := context.WithCancel(t.Context())
	cancel()
	session := newFakeSession(sessionCtx)
	observer := &recordingObserver{}
	h := newTestGroupHandler(cfg, HandlerFunc(func(context.Context, []Message) error {
		t.Fatal("handler must not be called")
		return nil
	}), observer)

	raw := []*sarama.ConsumerMessage{{Topic: "topic-1", Partition: 0, Offset: 1}}
	err := h.processBatch(session, raw, 1)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("processBatch() error = %v, want context.Canceled", err)
	}
	if session.commits() != 0 || len(session.markedMessages()) != 0 {
		t.Fatalf("session changed: commits=%d marked=%d", session.commits(), len(session.markedMessages()))
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.batches) != 0 || len(observer.batchResults) != 0 {
		t.Fatalf("observer calls = %d/%d, want 0/0", len(observer.batches), len(observer.batchResults))
	}
}

func TestConvertMessages(t *testing.T) {
	t.Parallel()

	raw := []*sarama.ConsumerMessage{
		{
			Topic:     "topic-1",
			Partition: 3,
			Offset:    42,
			Key:       []byte("key"),
			Value:     []byte("value"),
			Headers: []*sarama.RecordHeader{
				{Key: []byte("h1"), Value: []byte("v1")},
				{Key: []byte("h2"), Value: nil},
			},
		},
		nil,
	}
	got := convertMessages(raw)
	if len(got) != 2 {
		t.Fatalf("len(messages) = %d, want 2", len(got))
	}
	if got[0].Topic != "topic-1" || got[0].Partition != 3 || got[0].Offset != 42 {
		t.Fatalf("messages[0] = %+v", got[0])
	}
	if string(got[0].Key) != "key" || string(got[0].Value) != "value" {
		t.Fatalf("messages[0] key/value = %q/%q", got[0].Key, got[0].Value)
	}
	if len(got[0].Headers) != 2 ||
		got[0].Headers[0].Key != "h1" || string(got[0].Headers[0].Value) != "v1" ||
		got[0].Headers[1].Key != "h2" || got[0].Headers[1].Value != nil {
		t.Fatalf("messages[0] headers = %+v", got[0].Headers)
	}
	if !reflect.DeepEqual(got[1], Message{}) {
		t.Fatalf("messages[1] = %+v, want zero Message", got[1])
	}

	// Проверяем независимость копий.
	raw[0].Key[0] = 'X'
	raw[0].Value[0] = 'Y'
	raw[0].Headers[0].Value[0] = 'Z'
	if string(got[0].Key) != "key" || string(got[0].Value) != "value" {
		t.Fatalf("converted key/value changed: %q/%q", got[0].Key, got[0].Value)
	}
	if string(got[0].Headers[0].Value) != "v1" {
		t.Fatalf("converted header changed: %q", got[0].Headers[0].Value)
	}
}
