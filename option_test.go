package kafkabus

import (
	"context"
	"errors"
	"testing"

	"github.com/IBM/sarama"
)

func TestApplyOptions(t *testing.T) {
	t.Parallel()

	opts, err := applyOptions(nil)
	if err != nil {
		t.Fatalf("applyOptions(nil) error = %v", err)
	}
	if opts.observer != nil || opts.observerPanicHandler != nil || len(opts.saramaConfig) != 0 {
		t.Fatalf("applyOptions(nil) = %+v, want zero options", opts)
	}

	opts, err = applyOptions([]Option{
		nil,
		WithObserver(nil),
		WithObserverPanicHandler(nil),
		WithSaramaConfig(nil),
	})
	if err != nil {
		t.Fatalf("applyOptions(nil options) error = %v", err)
	}
	if opts.observer != nil || opts.observerPanicHandler != nil || len(opts.saramaConfig) != 0 {
		t.Fatalf("applyOptions(nil options) = %+v, want zero options", opts)
	}
}

func TestApplyOptionsSetsValues(t *testing.T) {
	t.Parallel()

	observer := &recordingObserver{}
	panicHandlerCalled := false
	panicHandler := func(context.Context, ObserverPanicInfo) {
		panicHandlerCalled = true
	}
	firstConfigCalled := false
	secondConfigCalled := false
	opts, err := applyOptions([]Option{
		WithObserver(observer),
		WithObserverPanicHandler(panicHandler),
		WithSaramaConfig(func(*sarama.Config) error {
			firstConfigCalled = true
			return nil
		}),
		WithSaramaConfig(func(*sarama.Config) error {
			secondConfigCalled = true
			return nil
		}),
	})
	if err != nil {
		t.Fatalf("applyOptions() error = %v", err)
	}
	if opts.observer != observer {
		t.Fatal("WithObserver did not set observer")
	}
	if opts.observerPanicHandler == nil {
		t.Fatal("WithObserverPanicHandler did not set handler")
	}
	opts.observerPanicHandler(t.Context(), ObserverPanicInfo{})
	if !panicHandlerCalled {
		t.Fatal("applied panic handler was not called")
	}
	if len(opts.saramaConfig) != 2 {
		t.Fatalf("len(saramaConfig) = %d, want 2", len(opts.saramaConfig))
	}
	if err := opts.saramaConfig[0](sarama.NewConfig()); err != nil {
		t.Fatalf("first sarama config error = %v", err)
	}
	if err := opts.saramaConfig[1](sarama.NewConfig()); err != nil {
		t.Fatalf("second sarama config error = %v", err)
	}
	if !firstConfigCalled || !secondConfigCalled {
		t.Fatalf("sarama config functions called = %v/%v, want both", firstConfigCalled, secondConfigCalled)
	}
}

func TestApplyOptionsStopsOnError(t *testing.T) {
	t.Parallel()

	optErr := errors.New("option failed")
	calls := 0
	_, err := applyOptions([]Option{
		func(*options) error {
			calls++
			return nil
		},
		func(*options) error {
			calls++
			return optErr
		},
		func(*options) error {
			calls++
			return nil
		},
	})
	if !errors.Is(err, optErr) {
		t.Fatalf("applyOptions() error = %v, want option error", err)
	}
	if calls != 2 {
		t.Fatalf("option calls = %d, want 2", calls)
	}
}
