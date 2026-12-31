package kafkabus

import "context"

// Handler обрабатывает батч сообщений одного топика и партиции.
//
// Если Handler вернул ошибку или запаниковал, offset'ы батча не коммитятся,
// а батч повторяется с экспоненциальной задержкой (RetryBackoff и
// MaxRetryBackoff), пока не будет обработан или сессия не завершится.
// Повторная обработка останавливает чтение партиции и даёт обратное давление.
// Handler должен быть идемпотентным: Kafka и библиотека гарантируют доставку
// at-least-once. Если сообщение безнадёжно (poison message), Handler должен
// сам отправить его в DLQ и вернуть nil, чтобы не блокировать партицию.
// Handler обязан учитывать отмену ctx, особенно при graceful shutdown.
type Handler interface {
	HandleBatch(ctx context.Context, messages []Message) error
}

// HandlerFunc — адаптер функции под Handler.
type HandlerFunc func(ctx context.Context, messages []Message) error

// HandleBatch реализует Handler.
func (f HandlerFunc) HandleBatch(ctx context.Context, messages []Message) error {
	return f(ctx, messages)
}
