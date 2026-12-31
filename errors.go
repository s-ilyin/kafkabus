package kafkabus

import (
	"errors"
	"fmt"
	"runtime/debug"
)

var (
	// ErrInvalidConfig возвращается при некорректной конфигурации.
	ErrInvalidConfig = errors.New("kafkabus: invalid config")
	// ErrNilHandler возвращается, если consumer создан без handler.
	ErrNilHandler = errors.New("kafkabus: nil handler")
	// ErrNilContext возвращается, если передан nil context.
	ErrNilContext = errors.New("kafkabus: nil context")
	// ErrAlreadyStarted возвращается при повторном Start consumer.
	ErrAlreadyStarted = errors.New("kafkabus: consumer already started")
	// ErrStopped возвращается при попытке запустить остановленный consumer.
	ErrStopped = errors.New("kafkabus: consumer stopped")
	// ErrShutdownTimeout возвращается, если Stop не дождался завершения.
	ErrShutdownTimeout = errors.New("kafkabus: shutdown timeout")
	// ErrClosed возвращается при использовании закрытого producer.
	ErrClosed = errors.New("kafkabus: producer closed")
	// ErrInvalidMessage возвращается при некорректном сообщении для отправки.
	ErrInvalidMessage = errors.New("kafkabus: invalid message")
)

// PanicError содержит значение паники и стек горутины.
type PanicError struct {
	Value any
	Stack []byte
}

// Error возвращает текстовое описание паники.
func (e *PanicError) Error() string {
	if e == nil {
		return "panic: <nil>"
	}
	return fmt.Sprintf("panic: %v", e.Value)
}

// Unwrap возвращает значение паники, если оно реализует error.
func (e *PanicError) Unwrap() error {
	if e == nil {
		return nil
	}
	err, _ := e.Value.(error)
	return err
}

func newPanicError(value any) *PanicError {
	return &PanicError{Value: value, Stack: debug.Stack()}
}
