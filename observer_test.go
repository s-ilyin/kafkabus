package kafkabus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

type panicObserver struct{}

func (panicObserver) StartConsumer(context.Context, ConsumerInfo) {
	panic("panic in StartConsumer")
}

func (panicObserver) StopConsumer(context.Context, ConsumerInfo) {
	panic("panic in StopConsumer")
}

func (panicObserver) StartSession(context.Context, SessionInfo) {
	panic("panic in StartSession")
}

func (panicObserver) EndSession(context.Context, SessionInfo) {
	panic("panic in EndSession")
}

func (panicObserver) StartBatch(context.Context, BatchInfo) (context.Context, func(BatchResult)) {
	panic("panic in StartBatch")
}

func (panicObserver) ConsumerError(context.Context, ErrorInfo) {
	panic("panic in ConsumerError")
}

func (panicObserver) PartitionLag(context.Context, PartitionLagInfo) {
	panic("panic in PartitionLag")
}

func (panicObserver) StartProduce(context.Context, ProduceInfo) (context.Context, func(ProduceOutcome)) {
	panic("panic in StartProduce")
}

type panicRecorder struct {
	mu      sync.Mutex
	methods []string
	panics  []*PanicError
}

func (r *panicRecorder) handle(_ context.Context, info ObserverPanicInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.methods = append(r.methods, info.Method)
	r.panics = append(r.panics, info.Panic)
}

func (r *panicRecorder) snapshot() ([]string, []*PanicError) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.methods...), append([]*PanicError(nil), r.panics...)
}

func TestObserverRuntimeRecoversPanics(t *testing.T) {
	t.Parallel()

	recorder := &panicRecorder{}
	runtime := newObserverRuntime(panicObserver{}, recorder.handle)
	ctx := t.Context()

	runtime.startConsumer(ctx, ConsumerInfo{GroupID: "group"})
	runtime.startSession(ctx, SessionInfo{GroupID: "group"})
	runtime.consumerError(ctx, ErrorInfo{GroupID: "group"})
	runtime.partitionLag(ctx, PartitionLagInfo{GroupID: "group", Topic: "topic"})
	batchCtx, finishBatch := runtime.startBatch(ctx, BatchInfo{GroupID: "group"})
	if batchCtx != ctx {
		t.Fatal("startBatch() did not return parent context after panic")
	}
	finishBatch(BatchResult{})
	produceCtx, finishProduce := runtime.startProduce(ctx, ProduceInfo{Count: 1})
	if produceCtx != ctx {
		t.Fatal("startProduce() did not return parent context after panic")
	}
	finishProduce(ProduceOutcome{Count: 1})
	runtime.endSession(ctx, SessionInfo{GroupID: "group"})
	runtime.stopConsumer(ctx, ConsumerInfo{GroupID: "group"})

	methods, panics := recorder.snapshot()
	wantMethods := []string{
		"StartConsumer", "StartSession", "ConsumerError", "PartitionLag", "StartBatch", "StartProduce", "EndSession", "StopConsumer",
	}
	if len(methods) != len(wantMethods) {
		t.Fatalf("panic methods = %v, want %v", methods, wantMethods)
	}
	for i := range wantMethods {
		if methods[i] != wantMethods[i] {
			t.Fatalf("panic methods = %v, want %v", methods, wantMethods)
		}
		if panics[i] == nil || len(panics[i].Stack) == 0 {
			t.Fatalf("panic info[%d] = %+v, want stack trace", i, panics[i])
		}
	}
	if panics[0].Value != "panic in StartConsumer" {
		t.Fatalf("first panic value = %v", panics[0].Value)
	}
}

type finishPanicObserver struct {
	batchCalls   atomic.Int32
	produceCalls atomic.Int32
}

func (*finishPanicObserver) StartConsumer(context.Context, ConsumerInfo) {}

func (*finishPanicObserver) StopConsumer(context.Context, ConsumerInfo) {}

func (*finishPanicObserver) StartSession(context.Context, SessionInfo) {}

func (*finishPanicObserver) EndSession(context.Context, SessionInfo) {}

func (o *finishPanicObserver) StartBatch(ctx context.Context, _ BatchInfo) (context.Context, func(BatchResult)) {
	return ctx, func(BatchResult) {
		o.batchCalls.Add(1)
		panic("panic in FinishBatch")
	}
}

func (*finishPanicObserver) ConsumerError(context.Context, ErrorInfo) {}

func (o *finishPanicObserver) StartProduce(ctx context.Context, _ ProduceInfo) (context.Context, func(ProduceOutcome)) {
	return ctx, func(ProduceOutcome) {
		o.produceCalls.Add(1)
		panic("panic in FinishProduce")
	}
}

func TestObserverRuntimeRecoversFinishPanicOnce(t *testing.T) {
	t.Parallel()

	observer := &finishPanicObserver{}
	recorder := &panicRecorder{}
	runtime := newObserverRuntime(observer, recorder.handle)
	ctx := t.Context()

	_, finishBatch := runtime.startBatch(ctx, BatchInfo{})
	finishBatch(BatchResult{})
	finishBatch(BatchResult{Committed: true})
	_, finishProduce := runtime.startProduce(ctx, ProduceInfo{})
	finishProduce(ProduceOutcome{})
	finishProduce(ProduceOutcome{Count: 1})

	if observer.batchCalls.Load() != 1 {
		t.Fatalf("batch finish calls = %d, want 1", observer.batchCalls.Load())
	}
	if observer.produceCalls.Load() != 1 {
		t.Fatalf("produce finish calls = %d, want 1", observer.produceCalls.Load())
	}
	methods, panics := recorder.snapshot()
	wantMethods := []string{"FinishBatch", "FinishProduce"}
	if len(methods) != len(wantMethods) {
		t.Fatalf("panic methods = %v, want %v", methods, wantMethods)
	}
	for i := range wantMethods {
		if methods[i] != wantMethods[i] {
			t.Fatalf("panic methods = %v, want %v", methods, wantMethods)
		}
		if panics[i] == nil || panics[i].Value != "panic in "+wantMethods[i] {
			t.Fatalf("panic info[%d] = %+v", i, panics[i])
		}
	}
}

type finishErrorObserver struct {
	finishErr error
}

func (*finishErrorObserver) StartConsumer(context.Context, ConsumerInfo) {}

func (*finishErrorObserver) StopConsumer(context.Context, ConsumerInfo) {}

func (*finishErrorObserver) StartSession(context.Context, SessionInfo) {}

func (*finishErrorObserver) EndSession(context.Context, SessionInfo) {}

func (o *finishErrorObserver) StartBatch(ctx context.Context, _ BatchInfo) (context.Context, func(BatchResult)) {
	return ctx, func(BatchResult) {
		panic(o.finishErr)
	}
}

func (*finishErrorObserver) ConsumerError(context.Context, ErrorInfo) {}

func (o *finishErrorObserver) StartProduce(ctx context.Context, _ ProduceInfo) (context.Context, func(ProduceOutcome)) {
	return ctx, func(ProduceOutcome) {
		panic(o.finishErr)
	}
}

func TestObserverRuntimePanicErrorUnwrap(t *testing.T) {
	t.Parallel()

	finishErr := errors.New("finish failed")
	recorder := &panicRecorder{}
	runtime := newObserverRuntime(&finishErrorObserver{finishErr: finishErr}, recorder.handle)
	_, finishBatch := runtime.startBatch(t.Context(), BatchInfo{})
	finishBatch(BatchResult{})
	_, finishProduce := runtime.startProduce(t.Context(), ProduceInfo{})
	finishProduce(ProduceOutcome{})

	_, panics := recorder.snapshot()
	if len(panics) != 2 {
		t.Fatalf("panics = %d, want 2", len(panics))
	}
	for i, panicErr := range panics {
		if !errors.Is(panicErr, finishErr) {
			t.Fatalf("panics[%d] = %v, want Unwrap to finishErr", i, panicErr)
		}
	}
}

type nilValuesObserver struct{}

func (nilValuesObserver) StartConsumer(context.Context, ConsumerInfo) {}

func (nilValuesObserver) StopConsumer(context.Context, ConsumerInfo) {}

func (nilValuesObserver) StartSession(context.Context, SessionInfo) {}

func (nilValuesObserver) EndSession(context.Context, SessionInfo) {}

func (nilValuesObserver) StartBatch(context.Context, BatchInfo) (context.Context, func(BatchResult)) {
	return nil, nil
}

func (nilValuesObserver) ConsumerError(context.Context, ErrorInfo) {}

func (nilValuesObserver) StartProduce(context.Context, ProduceInfo) (context.Context, func(ProduceOutcome)) {
	return nil, nil
}

func TestObserverRuntimeReplacesNilContextAndFinish(t *testing.T) {
	t.Parallel()

	runtime := newObserverRuntime(nilValuesObserver{}, nil)
	ctx := t.Context()

	batchCtx, finishBatch := runtime.startBatch(ctx, BatchInfo{})
	if batchCtx != ctx {
		t.Fatal("startBatch() did not replace nil context")
	}
	if finishBatch == nil {
		t.Fatal("startBatch() returned nil finish")
	}
	finishBatch(BatchResult{})

	produceCtx, finishProduce := runtime.startProduce(ctx, ProduceInfo{})
	if produceCtx != ctx {
		t.Fatal("startProduce() did not replace nil context")
	}
	if finishProduce == nil {
		t.Fatal("startProduce() returned nil finish")
	}
	finishProduce(ProduceOutcome{})
}

type customContextObserver struct {
	batchCtx     context.Context
	produceCtx   context.Context
	batchCalls   atomic.Int32
	produceCalls atomic.Int32
}

func (*customContextObserver) StartConsumer(context.Context, ConsumerInfo) {}

func (*customContextObserver) StopConsumer(context.Context, ConsumerInfo) {}

func (*customContextObserver) StartSession(context.Context, SessionInfo) {}

func (*customContextObserver) EndSession(context.Context, SessionInfo) {}

func (o *customContextObserver) StartBatch(context.Context, BatchInfo) (context.Context, func(BatchResult)) {
	return o.batchCtx, func(BatchResult) {
		o.batchCalls.Add(1)
	}
}

func (*customContextObserver) ConsumerError(context.Context, ErrorInfo) {}

func (o *customContextObserver) StartProduce(context.Context, ProduceInfo) (context.Context, func(ProduceOutcome)) {
	return o.produceCtx, func(ProduceOutcome) {
		o.produceCalls.Add(1)
	}
}

type observerContextKey string

const (
	batchContextKey   observerContextKey = "batch"
	produceContextKey observerContextKey = "produce"
)

func TestObserverRuntimeReturnsCustomContext(t *testing.T) {
	t.Parallel()

	batchCtx := context.WithValue(t.Context(), batchContextKey, "batch")
	produceCtx := context.WithValue(t.Context(), produceContextKey, "produce")
	observer := &customContextObserver{batchCtx: batchCtx, produceCtx: produceCtx}
	runtime := newObserverRuntime(observer, nil)

	gotBatchCtx, finishBatch := runtime.startBatch(t.Context(), BatchInfo{})
	if gotBatchCtx != batchCtx {
		t.Fatal("startBatch() did not return observer context")
	}
	finishBatch(BatchResult{})
	finishBatch(BatchResult{Committed: true})
	gotProduceCtx, finishProduce := runtime.startProduce(t.Context(), ProduceInfo{})
	if gotProduceCtx != produceCtx {
		t.Fatal("startProduce() did not return observer context")
	}
	finishProduce(ProduceOutcome{})
	finishProduce(ProduceOutcome{Count: 1})

	if observer.batchCalls.Load() != 1 {
		t.Fatalf("batch finish calls = %d, want 1", observer.batchCalls.Load())
	}
	if observer.produceCalls.Load() != 1 {
		t.Fatalf("produce finish calls = %d, want 1", observer.produceCalls.Load())
	}
}

func TestObserverRuntimeSwallowsPanicHandlerPanic(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	runtime := newObserverRuntime(panicObserver{}, func(context.Context, ObserverPanicInfo) {
		calls.Add(1)
		panic("panic in handler")
	})

	runtime.startConsumer(t.Context(), ConsumerInfo{})
	runtime.consumerError(t.Context(), ErrorInfo{})
	runtime.stopConsumer(t.Context(), ConsumerInfo{})
	if calls.Load() != 3 {
		t.Fatalf("panic handler calls = %d, want 3", calls.Load())
	}

	runtimeNoHandler := newObserverRuntime(panicObserver{}, nil)
	runtimeNoHandler.startConsumer(t.Context(), ConsumerInfo{})
}

func TestNopObserver(t *testing.T) {
	t.Parallel()

	var observer NopObserver
	observer.StartConsumer(t.Context(), ConsumerInfo{})
	observer.StopConsumer(t.Context(), ConsumerInfo{})
	observer.StartSession(t.Context(), SessionInfo{})
	observer.EndSession(t.Context(), SessionInfo{})
	observer.ConsumerError(t.Context(), ErrorInfo{})
	observer.PartitionLag(t.Context(), PartitionLagInfo{})
	ctx, finishBatch := observer.StartBatch(t.Context(), BatchInfo{})
	if ctx != t.Context() {
		t.Fatal("StartBatch() did not return input context")
	}
	finishBatch(BatchResult{})
	ctx, finishProduce := observer.StartProduce(t.Context(), ProduceInfo{})
	if ctx != t.Context() {
		t.Fatal("StartProduce() did not return input context")
	}
	finishProduce(ProduceOutcome{})
}

// flakyObserver проверяет, что паники во всех хуках Observer не ломают
// обработку батчей и не мешают повторам.
type flakyObserver struct{}

func (flakyObserver) StartConsumer(context.Context, ConsumerInfo) {
	panic("panic in StartConsumer")
}

func (flakyObserver) StopConsumer(context.Context, ConsumerInfo) {
	panic("panic in StopConsumer")
}

func (flakyObserver) StartSession(context.Context, SessionInfo) {
	panic("panic in StartSession")
}

func (flakyObserver) EndSession(context.Context, SessionInfo) {
	panic("panic in EndSession")
}

func (flakyObserver) StartBatch(ctx context.Context, _ BatchInfo) (context.Context, func(BatchResult)) {
	return ctx, func(BatchResult) {
		panic("panic in FinishBatch")
	}
}

func (flakyObserver) ConsumerError(context.Context, ErrorInfo) {
	panic("panic in ConsumerError")
}

func (flakyObserver) StartProduce(ctx context.Context, _ ProduceInfo) (context.Context, func(ProduceOutcome)) {
	return ctx, func(ProduceOutcome) {
		panic("panic in FinishProduce")
	}
}

func TestConsumerWorksWithPanickingObserver(t *testing.T) {
	t.Parallel()

	cfg := defaultTestConsumerConfig()
	cfg.BatchSize = 1
	cfg.BatchFlushTimeout = time.Hour
	cfg.BatchProcessingTimeout = time.Second
	cfg.RetryBackoff = time.Millisecond
	cfg.MaxRetryBackoff = 2 * time.Millisecond

	handlerErr := errors.New("first attempt failed")
	var calls atomic.Int32
	handler := HandlerFunc(func(context.Context, []Message) error {
		if calls.Add(1) == 1 {
			return handlerErr
		}
		return nil
	})

	group := newFakeConsumerGroup()
	committed := make(chan struct{}, 1)
	group.setConsume(func(ctx context.Context, _ []string, h sarama.ConsumerGroupHandler) error {
		session := newFakeSession(ctx)
		ch := make(chan *sarama.ConsumerMessage, 1)
		ch <- &sarama.ConsumerMessage{Topic: "topic-1", Partition: 0, Offset: 9}
		close(ch)
		claim := &fakeClaim{topic: "topic-1", partition: 0, messages: ch}
		if err := h.Setup(session); err != nil {
			return err
		}
		if err := h.ConsumeClaim(session, claim); err != nil {
			return err
		}
		if err := h.Cleanup(session); err != nil {
			return err
		}
		if session.commits() > 0 {
			select {
			case committed <- struct{}{}:
			default:
			}
		}
		<-ctx.Done()
		return ctx.Err()
	})

	recorder := &panicRecorder{}
	consumer := newTestConsumer(t, cfg, handler, group,
		WithObserver(flakyObserver{}),
		WithObserverPanicHandler(recorder.handle),
	)
	if err := consumer.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	select {
	case <-committed:
	case <-time.After(time.Second):
		t.Fatal("batch was not committed")
	}
	if err := consumer.Stop(t.Context()); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2", calls.Load())
	}

	methods, _ := recorder.snapshot()
	expected := map[string]int{
		"StartConsumer": 1,
		"StartSession":  1,
		"FinishBatch":   2,
		"EndSession":    1,
		"StopConsumer":  1,
	}
	got := make(map[string]int, len(methods))
	for _, method := range methods {
		got[method]++
	}
	if len(got) != len(expected) {
		t.Fatalf("observer panic methods = %v, want %v", got, expected)
	}
	for method, count := range expected {
		if got[method] != count {
			t.Fatalf("observer panic methods = %v, want %v", got, expected)
		}
	}
}
