package kafkabus

import (
	"errors"
	"testing"
)

func TestPanicError(t *testing.T) {
	t.Parallel()

	var nilErr *PanicError
	if got := nilErr.Error(); got != "panic: <nil>" {
		t.Fatalf("nil PanicError.Error() = %q", got)
	}
	if nilErr.Unwrap() != nil {
		t.Fatal("nil PanicError.Unwrap() != nil")
	}

	underlying := errors.New("boom")
	errWithError := &PanicError{Value: underlying}
	if got := errWithError.Error(); got != "panic: boom" {
		t.Fatalf("PanicError.Error() = %q", got)
	}
	if !errors.Is(errWithError, underlying) {
		t.Fatal("errors.Is(PanicError, underlying) = false")
	}

	errWithValue := &PanicError{Value: 42}
	if got := errWithValue.Error(); got != "panic: 42" {
		t.Fatalf("PanicError.Error() = %q", got)
	}
	if errWithValue.Unwrap() != nil {
		t.Fatalf("PanicError.Unwrap() = %v, want nil", errWithValue.Unwrap())
	}

	captured := newPanicError("boom")
	if captured.Value != "boom" {
		t.Fatalf("newPanicError().Value = %v, want boom", captured.Value)
	}
	if len(captured.Stack) == 0 {
		t.Fatal("newPanicError().Stack is empty")
	}
}
