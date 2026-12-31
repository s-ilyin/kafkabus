package kafkabus

import "github.com/IBM/sarama"

type options struct {
	observer             Observer
	observerPanicHandler ObserverPanicHandler
	saramaConfig         []func(*sarama.Config) error
}

// Option настраивает consumer или producer.
type Option func(*options) error

// WithObserver подключает Observer. Nil заменяется на NopObserver.
func WithObserver(observer Observer) Option {
	return func(opts *options) error {
		if observer != nil {
			opts.observer = observer
		}
		return nil
	}
}

// WithObserverPanicHandler задаёт обработчик паник в Observer.
// Nil игнорируется.
func WithObserverPanicHandler(handler ObserverPanicHandler) Option {
	return func(opts *options) error {
		if handler != nil {
			opts.observerPanicHandler = handler
		}
		return nil
	}
}

// WithSaramaConfig добавляет функцию настройки Sarama config.
// Функции применяются по порядку после значений из ConsumerConfig или
// ProducerConfig. Это расширенная точка для TLS, SASL, версии брокера и
// других параметров, которых нет в основной конфигурации. Итоговый
// sarama.Config проверяется через Validate().
//
// После применения функций библиотека сохраняет свои инварианты: для
// consumer auto commit принудительно выключается, для producer включаются
// Return.Successes/Return.Errors, а при включённой идемпотентности
// выставляются RequiredAcks=WaitForAll и Net.MaxOpenRequests=1.
func WithSaramaConfig(configure func(*sarama.Config) error) Option {
	return func(opts *options) error {
		if configure != nil {
			opts.saramaConfig = append(opts.saramaConfig, configure)
		}
		return nil
	}
}

func applyOptions(opts []Option) (options, error) {
	result := options{}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&result); err != nil {
			return options{}, err
		}
	}
	return result, nil
}
