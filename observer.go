package kafkabus

import (
	"context"
	"sync"
	"time"
)

// ConsumerInfo описывает запуск и остановку consumer.
type ConsumerInfo struct {
	GroupID string
	Topics  []string
}

// SessionInfo описывает сессию consumer group.
type SessionInfo struct {
	// GroupID — имя consumer group.
	GroupID string
	// Claims — назначенные топики и их партиции.
	Claims map[string][]int32
	// Duration — длительность сессии. Ноль в StartSession.
	Duration time.Duration
}

// BatchInfo описывает батч, переданный в handler.
type BatchInfo struct {
	GroupID     string
	Topic       string
	Partition   int32
	FirstOffset int64
	LastOffset  int64
	Count       int
	// Attempt — номер попытки обработки батча, начиная с 1. При повторе
	// увеличивается.
	Attempt int
}

// BatchResult — итог обработки батча.
type BatchResult struct {
	Err       error
	Committed bool
}

// ErrorInfo описывает ошибку работы consumer.
type ErrorInfo struct {
	GroupID string
	Err     error
}

// ProduceInfo описывает вызов ProduceBatch.
type ProduceInfo struct {
	Count int
}

// ProduceOutcome — итог ProduceBatch.
type ProduceOutcome struct {
	Count  int
	Failed int
	Err    error
}

// PartitionLagInfo описывает отставание consumer'а по одной партиции.
type PartitionLagInfo struct {
	GroupID       string
	Topic         string
	Partition     int32
	NextOffset    int64
	HighWaterMark int64
	Lag           int64
}

// ObserverPanicInfo описывает панику в методе Observer или его finish-функции.
type ObserverPanicInfo struct {
	// Method — имя метода Observer.
	Method string
	// Panic — перехваченная паника со stack trace.
	Panic *PanicError
}

// ObserverPanicHandler обрабатывает паники в Observer.
type ObserverPanicHandler func(ctx context.Context, info ObserverPanicInfo)

// Observer — хук наблюдаемости consumer и producer.
//
// Реализация должна быть безопасна для одновременных вызовов. StartBatch и
// StartProduce возвращают контекст для дочерних операций (например, span) и
// функцию завершения, которая вызывается ровно один раз. Контекст из
// StartBatch передаётся Handler'у; у producer дочерних операций с контекстом
// нет. Nil-контекст или nil-функция завершения заменяются безопасными
// значениями.
//
// Паника в любом методе Observer или в функции завершения перехватывается и
// передаётся в WithObserverPanicHandler, если он задан.
type Observer interface {
	StartConsumer(ctx context.Context, info ConsumerInfo)
	StopConsumer(ctx context.Context, info ConsumerInfo)
	StartSession(ctx context.Context, info SessionInfo)
	EndSession(ctx context.Context, info SessionInfo)
	StartBatch(ctx context.Context, info BatchInfo) (context.Context, func(BatchResult))
	ConsumerError(ctx context.Context, info ErrorInfo)
	StartProduce(ctx context.Context, info ProduceInfo) (context.Context, func(ProduceOutcome))
}

// LagObserver — необязательное расширение Observer для получения отставания
// consumer'а по партициям.
//
// Метод вызывается при старте claim, перед каждой попыткой обработки батча и
// после успешного коммита батча. Lag вычисляется как HighWaterMark -
// NextOffset и не бывает отрицательным. Реализация должна быть безопасна для
// одновременных вызовов; паника перехватывается так же, как в Observer.
type LagObserver interface {
	PartitionLag(ctx context.Context, info PartitionLagInfo)
}

// NopObserver — Observer без побочных эффектов. Его можно встраивать в
// собственные реализации.
type NopObserver struct{}

var (
	_ Observer    = NopObserver{}
	_ LagObserver = NopObserver{}
)

// StartConsumer реализует Observer.
func (NopObserver) StartConsumer(context.Context, ConsumerInfo) {}

// StopConsumer реализует Observer.
func (NopObserver) StopConsumer(context.Context, ConsumerInfo) {}

// StartSession реализует Observer.
func (NopObserver) StartSession(context.Context, SessionInfo) {}

// EndSession реализует Observer.
func (NopObserver) EndSession(context.Context, SessionInfo) {}

// StartBatch реализует Observer.
func (NopObserver) StartBatch(ctx context.Context, _ BatchInfo) (context.Context, func(BatchResult)) {
	return ctx, func(BatchResult) {}
}

// ConsumerError реализует Observer.
func (NopObserver) ConsumerError(context.Context, ErrorInfo) {}

// PartitionLag реализует LagObserver.
func (NopObserver) PartitionLag(context.Context, PartitionLagInfo) {}

// StartProduce реализует Observer.
func (NopObserver) StartProduce(ctx context.Context, _ ProduceInfo) (context.Context, func(ProduceOutcome)) {
	return ctx, func(ProduceOutcome) {}
}

type observerRuntime struct {
	observer             Observer
	lagObserver          LagObserver
	observerPanicHandler ObserverPanicHandler
}

func newObserverRuntime(observer Observer, panicHandler ObserverPanicHandler) *observerRuntime {
	if observer == nil {
		observer = NopObserver{}
	}
	lagObserver, _ := observer.(LagObserver)
	return &observerRuntime{
		observer:             observer,
		lagObserver:          lagObserver,
		observerPanicHandler: panicHandler,
	}
}

func (r *observerRuntime) call(ctx context.Context, method string, fn func()) {
	defer func() {
		if recovered := recover(); recovered != nil {
			r.reportPanic(ctx, method, newPanicError(recovered))
		}
	}()
	fn()
}

func (r *observerRuntime) reportPanic(ctx context.Context, method string, panicErr *PanicError) {
	if r.observerPanicHandler == nil {
		return
	}
	defer func() {
		// Паника в обработчике паник не должна ронять consumer или producer.
		_ = recover()
	}()
	r.observerPanicHandler(ctx, ObserverPanicInfo{Method: method, Panic: panicErr})
}

func (r *observerRuntime) startConsumer(ctx context.Context, info ConsumerInfo) {
	r.call(ctx, "StartConsumer", func() {
		r.observer.StartConsumer(ctx, info)
	})
}

func (r *observerRuntime) stopConsumer(ctx context.Context, info ConsumerInfo) {
	r.call(ctx, "StopConsumer", func() {
		r.observer.StopConsumer(ctx, info)
	})
}

func (r *observerRuntime) startSession(ctx context.Context, info SessionInfo) {
	r.call(ctx, "StartSession", func() {
		r.observer.StartSession(ctx, info)
	})
}

func (r *observerRuntime) endSession(ctx context.Context, info SessionInfo) {
	r.call(ctx, "EndSession", func() {
		r.observer.EndSession(ctx, info)
	})
}

func (r *observerRuntime) consumerError(ctx context.Context, info ErrorInfo) {
	r.call(ctx, "ConsumerError", func() {
		r.observer.ConsumerError(ctx, info)
	})
}

func (r *observerRuntime) partitionLag(ctx context.Context, info PartitionLagInfo) {
	if r.lagObserver == nil {
		return
	}
	r.call(ctx, "PartitionLag", func() {
		r.lagObserver.PartitionLag(ctx, info)
	})
}

func (r *observerRuntime) startBatch(ctx context.Context, info BatchInfo) (context.Context, func(BatchResult)) {
	observedCtx, finish, panicErr := safeStartBatch(ctx, r.observer, info)
	if panicErr != nil {
		r.reportPanic(ctx, "StartBatch", panicErr)
		return ctx, func(BatchResult) {}
	}
	if observedCtx == nil {
		observedCtx = ctx
	}
	if finish == nil {
		return observedCtx, func(BatchResult) {}
	}
	return observedCtx, onceFinish(ctx, "FinishBatch", finish, r)
}

func safeStartBatch(ctx context.Context, observer Observer, info BatchInfo) (
	observedCtx context.Context,
	finish func(BatchResult),
	panicErr *PanicError,
) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicErr = newPanicError(recovered)
		}
	}()
	observedCtx, finish = observer.StartBatch(ctx, info)
	return observedCtx, finish, nil
}

func (r *observerRuntime) startProduce(ctx context.Context, info ProduceInfo) (context.Context, func(ProduceOutcome)) {
	observedCtx, finish, panicErr := safeStartProduce(ctx, r.observer, info)
	if panicErr != nil {
		r.reportPanic(ctx, "StartProduce", panicErr)
		return ctx, func(ProduceOutcome) {}
	}
	if observedCtx == nil {
		observedCtx = ctx
	}
	if finish == nil {
		return observedCtx, func(ProduceOutcome) {}
	}
	return observedCtx, onceFinish(ctx, "FinishProduce", finish, r)
}

func safeStartProduce(ctx context.Context, observer Observer, info ProduceInfo) (
	observedCtx context.Context,
	finish func(ProduceOutcome),
	panicErr *PanicError,
) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicErr = newPanicError(recovered)
		}
	}()
	observedCtx, finish = observer.StartProduce(ctx, info)
	return observedCtx, finish, nil
}

func onceFinish[T any](
	ctx context.Context,
	method string,
	finish func(T),
	runtime *observerRuntime,
) func(T) {
	var once sync.Once
	return func(result T) {
		once.Do(func() {
			runtime.call(ctx, method, func() {
				finish(result)
			})
		})
	}
}
