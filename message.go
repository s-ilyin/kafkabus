package kafkabus

import "time"

// Header — заголовок Kafka-сообщения. Порядок и дубли ключей сохраняются.
type Header struct {
	Key   string
	Value []byte
}

// Message — сообщение Kafka.
//
// Для consumer заполняются все поля. Для producer поля Topic, Key, Value,
// Headers и Timestamp используются при отправке, а Partition и Offset
// игнорируются.
type Message struct {
	Topic     string
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time
	Partition int32
	Offset    int64
}

// ProduceResult — результат отправки одного сообщения из ProduceBatch.
// Результаты возвращаются в порядке входного среза messages.
type ProduceResult struct {
	Topic     string
	Partition int32
	Offset    int64
	Error     error
}
