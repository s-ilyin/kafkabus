# kafkabus

Небольшая production-ориентированная библиотека для обработки Kafka на Go поверх [Sarama](https://github.com/IBM/sarama).

Библиотека решает две задачи:

- `Consumer` читает сообщения батчами, коммитит offset'ы только после успешной обработки, переживает ошибки, паники и ребалансы.
- `Producer` синхронно отправляет батч и возвращает результат для каждого сообщения в исходном порядке.

`kafkabus` не логирует и не навязывает метрики: события жизненного цикла, сессий, батчей и отправки доступны через интерфейс `Observer`. Сетевые таймауты настраиваются в `NetConfig`, а TLS, SASL, версия брокера и остальные параметры Sarama — через `WithSaramaConfig`.

## Установка

```bash
go get github.com/s-ilyin/kafkabus
```

Требуется Go 1.26+.

## Быстрый старт

### Consumer

```go
cfg := kafkabus.DefaultConsumerConfig()
cfg.Brokers = []string{"localhost:9092"}
cfg.GroupID = "orders-worker"
cfg.Topics = []string{"orders.events"}

handler := kafkabus.HandlerFunc(func(ctx context.Context, messages []kafkabus.Message) error {
    for _, msg := range messages {
        // Обработка должна быть идемпотентной: доставка at-least-once.
        if err := processOrderEvent(ctx, msg); err != nil {
            return err
        }
    }
    return nil
})

consumer, err := kafkabus.NewConsumer(cfg, handler)
if err != nil {
    log.Fatal(err)
}

if err := consumer.Start(ctx); err != nil {
    log.Fatal(err)
}
defer func() {
    stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    if err := consumer.Stop(stopCtx); err != nil {
        log.Printf("kafkabus consumer stop: %v", err)
    }
}()
```

`DefaultConsumerConfig()` заполняет разумные значения по умолчанию, но `Brokers`, `GroupID` и `Topics` обязательны и проверяются в `NewConsumer` (ошибка `ErrInvalidConfig`). `nil` handler отклоняется с `ErrNilHandler`.

### Producer

```go
cfg := kafkabus.DefaultProducerConfig()
cfg.Brokers = []string{"localhost:9092"}

producer, err := kafkabus.NewProducer(cfg)
if err != nil {
    log.Fatal(err)
}
defer producer.Close()

messages := []kafkabus.Message{
    {Topic: "orders.events", Key: []byte("order-1"), Value: []byte(`{"status":"paid"}`)},
    {Topic: "orders.events", Key: []byte("order-2"), Value: []byte(`{"status":"new"}`)},
}

results, err := producer.ProduceBatch(ctx, messages)
if err != nil {
    for i, result := range results {
        if result.Error != nil {
            log.Printf("message %d (topic %s) not produced: %v", i, result.Topic, result.Error)
        }
    }
}
```

`ProduceBatch` возвращает срез результатов той же длины и в том же порядке, что и входные сообщения. Успешные сообщения содержат `Partition` и `Offset`, неуспешные — `Error`. Если не отправлено хотя бы одно сообщение, возвращается ненулевая ошибка (объединённая через `errors.Join` при частичных ошибках), при этом успешные результаты остаются заполненными.

Контекст проверяется до начала отправки. Sarama `SyncProducer` не умеет прерывать уже начатый сетевой вызов, поэтому отмена контекста во время `SendMessages` не прерывает его.

## Модель сообщения

```go
type Header struct {
    Key   string
    Value []byte
}

type Message struct {
    Topic     string
    Key       []byte
    Value     []byte
    Headers   []Header
    Timestamp time.Time
    Partition int32
    Offset    int64
}
```

- Consumer заполняет все поля; `Key`, `Value` и значения заголовков копируются, поэтому handler может безопасно изменять их.
- Producer использует `Topic`, `Key`, `Value`, `Headers` и `Timestamp`; `Partition` и `Offset` игнорируются.
- Порядок и дубли ключей заголовков сохраняются.
- Нулевой `Timestamp` у producer означает время, которое выставит Sarama/брокер.

## Конфигурация

Все значения по умолчанию возвращают `DefaultConsumerConfig()` и `DefaultProducerConfig()`. Конфигурацию можно проверить отдельно через `Validate()`.

### ConsumerConfig

| Поле | По умолчанию | Описание |
|------|--------------|----------|
| `Brokers` | пусто | Адреса брокеров Kafka. Обязательно. |
| `GroupID` | пусто | Имя consumer group. Обязательно. |
| `Topics` | пусто | Уникальные непустые топики. Обязательно. |
| `AutoOffsetReset` | `OffsetEarliest` | `OffsetEarliest` или `OffsetLatest` при отсутствии сохранённого offset. |
| `BatchSize` | `100` | Максимальное число сообщений в батче. |
| `BatchFlushTimeout` | `100ms` | Максимальное время накопления неполного батча. |
| `BatchProcessingTimeout` | `30s` | Таймаут одной попытки обработки батча; `0` отключает дополнительный таймаут. |
| `SessionTimeout` | `0` (Sarama default) | Таймаут сессии consumer group. При положительном значении heartbeat выставляется как `SessionTimeout/3`. |
| `RetryBackoff` | `1s` | Начальная задержка повтора батча или `Consume`. |
| `MaxRetryBackoff` | `30s` | Максимальная задержка повтора. |
| `Net` | `DefaultNetConfig()` | Сетевые таймауты и TCP keepalive. |

`BatchSize`, `BatchFlushTimeout`, `RetryBackoff` должны быть `> 0`; `BatchProcessingTimeout` и `SessionTimeout` — `>= 0`; `MaxRetryBackoff >= RetryBackoff`; сетевые таймауты проверяются по правилам `NetConfig`.

### ProducerConfig

| Поле | По умолчанию | Описание |
|------|--------------|----------|
| `Brokers` | пусто | Адреса брокеров Kafka. Обязательно. |
| `Idempotent` | `false` | Идемпотентный producer. При включении требует `RequiredAcks=WaitForAll` и `Net.MaxOpenRequests=1`. |
| `Compression` | `CompressionSnappy` | `CompressionNone`, `CompressionGZIP`, `CompressionSnappy`, `CompressionLZ4`, `CompressionZSTD`. |
| `MaxMessageBytes` | `64 KiB` | Максимальный размер сообщения. |
| `Timeout` | `5s` | Таймаут ожидания ответа брокера. |
| `Net` | `DefaultNetConfig()` | Сетевые таймауты и TCP keepalive. `Net.ReadTimeout` должен быть больше `Timeout`. |

Producer всегда использует `WaitForAll`, hash-партиционирование по ключу и возвращает успехи/ошибки Sarama (это требуется `SyncProducer`). `RequiredAcks=WaitForAll` — инвариант библиотеки: он восстанавливается даже после `WithSaramaConfig`, чтобы нельзя было отключить подтверждение записи. При включённой идемпотентности дополнительно принудительно выставляется `Net.MaxOpenRequests=1`.

Producer по умолчанию работает в режиме at-least-once: `RequiredAcks=WaitForAll` и повторные отправки Sarama (`Retry.Max=3`). Если `ProduceBatch` вернул ошибку, сообщения с `Error != nil` не подтверждены брокером — вызывающий код должен повторить их отправку. Без `Idempotent=true` повтор после потерянного ack может создать дубликат, поэтому получатель/handler должен быть идемпотентным; включение `Idempotent` дополнительно защищает от дублей и переупорядочивания на стороне producer'а.

### NetConfig

| Поле | По умолчанию | Описание |
|------|--------------|----------|
| `DialTimeout` | `10s` | Таймаут установки соединения с брокером. |
| `ReadTimeout` | `30s` | Таймаут чтения ответа брокера. |
| `WriteTimeout` | `30s` | Таймаут записи запроса брокеру. |
| `KeepAlive` | `60s` | Период TCP keepalive; `0` отключает keepalive. |

`DialTimeout`, `ReadTimeout` и `WriteTimeout` должны быть `> 0`, `KeepAlive` — `>= 0`. Для producer дополнительно проверяется `ReadTimeout > Timeout`: иначе клиент оборвёт соединение раньше, чем брокер успеет ответить на produce-запрос. Сетевые значения применяются до вызова функций из `WithSaramaConfig`, поэтому их можно переопределить там; итоговая конфигурация всё равно проходит проверку совместимости таймаутов.

### Sarama и безопасность

`WithSaramaConfig` — расширенная точка настройки Sarama:

```go
consumer, err := kafkabus.NewConsumer(cfg, handler, kafkabus.WithSaramaConfig(func(sc *sarama.Config) error {
    sc.Net.TLS.Enable = true
    sc.Net.TLS.Config = tlsConfig

    sc.Net.SASL.Enable = true
    sc.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
    sc.Net.SASL.User = "user"
    sc.Net.SASL.Password = "password"
    sc.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
        return &scramClient{Hash: sha256.New}
    }
    return nil
}))
```

Функции применяются по порядку после параметров из `ConsumerConfig`/`ProducerConfig` (включая `NetConfig` и heartbeat), итоговый `sarama.Config` проверяется через `Validate()`. Библиотека сохраняет свои инварианты: consumer'у auto commit всегда выключается, producer'у включаются `Return.Successes`/`Return.Errors` и `RequiredAcks=WaitForAll`, а идемпотентность получает обязательные параметры. Для producer после пользовательских функций дополнительно проверяется `Net.ReadTimeout > Producer.Timeout`.

По умолчанию producer использует `sarama.NewHashPartitioner` (FNV-1a по ключу; сообщения без ключа распределяются случайно). Свою hash-функцию для выбора партиции можно задать через `WithSaramaConfig`:

```go
import "hash/fnv"

producer, err := kafkabus.NewProducer(cfg, kafkabus.WithSaramaConfig(func(sc *sarama.Config) error {
    sc.Producer.Partitioner = sarama.NewCustomHashPartitioner(fnv.New32a)
    return nil
}))
```

`NewCustomHashPartitioner` принимает `func() hash.Hash32` — конструктор нового экземпляра hasher'а. Вместо него можно использовать готовые партиционеры Sarama: `NewReferenceHashPartitioner` (Java-совместимый `abs`), `NewConsistentCRCHashPartitioner` (CRC32 как в librdkafka) или `NewMurmur2Partitioner` (murmur2 как в Java-клиенте).

## Жизненный цикл Consumer

- `NewConsumer` не подключается к Kafka: проверяются конфигурация, handler, опции и `sarama.Config`.
- `Start(ctx)` создаёт consumer group и запускает чтение в фоновой горутине. Ошибка подключения возвращается из `Start`; после неё consumer остаётся в исходном состоянии, и `Start` можно повторить.
- Повторный `Start` во время работы или запуска возвращает `ErrAlreadyStarted`. Запуск после остановки — `ErrStopped`.
- Отмена переданного в `Start` контекста останавливает consumer так же, как `Stop`, и закрывает consumer group.
- `Stop(ctx)` идемпотентен и безопасен при конкурентных вызовах. Он останавливает чтение, дожидается завершения handler'ов и закрытия consumer group до дедлайна `ctx`. Если дедлайн истёк, возвращается `ErrShutdownTimeout` (обёрнутый с ошибкой контекста), а остановка продолжается в фоне.
- `Stop` во время `Start` (пока создаётся consumer group) не блокируется на сети: `Start` после завершения подключения закроет group и вернёт `ErrStopped`.
- `Stop` до `Start` — no-op. `Start(nil)` и `Stop(nil)` возвращают `ErrNilContext`.
- Закрыть consumer и затем запустить его заново нельзя: создайте новый экземпляр.
- Ошибка закрытия consumer group возвращается из `Stop` и запоминается для повторных вызовов `Stop`.

Handler не может быть принудительно прерван, если игнорирует `ctx`: остановка ждёт его завершения или дедлайна, переданного в `Stop`. Поэтому handler должен уважать отмену контекста.

## Обработка батчей и offset'ы

Consumer читает каждый claim (топик/партиция) независимо и накапливает сообщения в батч. Батч закрывается при достижении `BatchSize` или по таймеру `BatchFlushTimeout`.

1. Handler получает батч сообщений одного топика и партиции.
2. Если handler вернул `nil`, все сообщения батча отмечаются через `MarkMessage`, после чего вызывается явный `session.Commit()`, и только затем батч считается обработанным.
3. Если handler вернул ошибку или запаниковал, offset'ы батча не отмечаются и не коммитятся. Батч повторяется целиком с экспоненциальной задержкой `RetryBackoff`, `2*RetryBackoff`, ... до `MaxRetryBackoff`, пока не завершится успешно или не будет отменена сессия. Повтор блокирует чтение этой партиции и создаёт обратное давление. Паника перехватывается и передаётся как `*PanicError` со stack trace (в observer и в цепочке ошибок через `errors.As`).
4. `BatchProcessingTimeout` ограничивает одну попытку обработки. Если таймаут истёк, батч не коммитится и повторяется, даже если handler проигнорировал контекст и вернул `nil`: результат обработки в этом случае неоднозначен. `0` отключает таймаут попытки, но контекст сессии всё равно отменяется при ребалансе и остановке.
5. При ребалансе, отзыве партиции или остановке незавершённый хвост батча не обрабатывается и не коммитится: после освобождения партиции он будет перечитан новым владельцем. Уже обработанные и закоммиченные батчи повторно не читаются.

Библиотека гарантирует at-least-once и **не** коммитит offset'ы до успешной обработки. Auto commit в Sarama принудительно выключен, в том числе при использовании `WithSaramaConfig`. Handler должен быть идемпотентным.

Встроенного DLQ нет. Если сообщение безнадёжно (poison message), handler должен сам отправить его в DLQ или обработать иначе и вернуть `nil`; иначе партиция будет повторять батч с задержкой и не продвинется дальше.

## Несколько топиков

Consumer — один handler на consumer group. Причина в модели Sarama: `ConsumeClaim` вызывается отдельно для каждой пары топик/партиция, поэтому батч всегда содержит сообщения одного топика и одной партиции.

Если топики обрабатываются общей логикой, используйте один handler и `switch` по `msg.Topic`:

```go
handler := kafkabus.HandlerFunc(func(ctx context.Context, messages []kafkabus.Message) error {
    for _, msg := range messages {
        switch msg.Topic {
        case "orders.events":
            // ...
        case "payments.events":
            // ...
        default:
            return fmt.Errorf("unexpected topic %q", msg.Topic)
        }
    }
    return nil
})
```

Если для топиков нужны разные handler'ы, создайте отдельные `Consumer` с собственными `GroupID`, `Topics`, батчами, ретраями и жизненным циклом. Так ошибка или poison message в одном потоке не блокирует другой. Consumer'ы можно останавливать параллельно:

```go
var wg sync.WaitGroup
for _, consumer := range consumers {
    wg.Add(1)
    go func() {
        defer wg.Done()
        stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
        defer cancel()
        if err := consumer.Stop(stopCtx); err != nil {
            log.Printf("kafkabus consumer stop: %v", err)
        }
    }()
}
wg.Wait()
```

## Наблюдаемость

```go
type Observer interface {
    StartConsumer(ctx context.Context, info ConsumerInfo)
    StopConsumer(ctx context.Context, info ConsumerInfo)
    StartSession(ctx context.Context, info SessionInfo)
    EndSession(ctx context.Context, info SessionInfo)
    StartBatch(ctx context.Context, info BatchInfo) (context.Context, func(BatchResult))
    ConsumerError(ctx context.Context, info ErrorInfo)
    StartProduce(ctx context.Context, info ProduceInfo) (context.Context, func(ProduceOutcome))
}

// Необязательное расширение Observer для метрик consumer lag.
type LagObserver interface {
    PartitionLag(ctx context.Context, info PartitionLagInfo)
}
```

- `StartConsumer` вызывается после успешного `Start` до запуска чтения, `StopConsumer` — один раз после закрытия consumer group. В `ConsumerInfo` передаются `GroupID` и копия `Topics`.
- `StartSession` и `EndSession` вызываются на каждую сессию consumer group (`Setup`/`Cleanup` в Sarama): при входе в группу и после ребаланса. `SessionInfo` содержит `GroupID`, копию назначенных партиций `Claims` и для `EndSession` длительность сессии `Duration`. Это подходящее место для метрик ребалансов и числа назначенных партиций.
- `BatchInfo` содержит `GroupID`, `Topic`, `Partition`, `FirstOffset`, `LastOffset`, `Count` и `Attempt` — номер попытки начиная с `1`. При повторе батча после ошибки или паники `Attempt` увеличивается, а offset'ы и `Count` остаются теми же.
- `StartBatch` вызывается на каждую попытку обработки батча. Возвращённая функция завершения получает `BatchResult{Err, Committed}` и вызывается ровно один раз; повторные вызовы безопасны. При ошибке или панике `Committed=false`, при успешном коммите — `Committed=true`.
- `ConsumerError` вызывается при ошибке `Consume` consumer group (например, проблемах join/rebalance), после чего consumer повторяет `Consume` с backoff.
- `LagObserver` — необязательное расширение: если `Observer` его реализует, `PartitionLag` вызывается при старте claim, перед каждой попыткой обработки батча и после успешного коммита. `PartitionLagInfo` содержит `GroupID`, `Topic`, `Partition`, `NextOffset` (следующий offset к обработке), `HighWaterMark` и `Lag = max(0, HighWaterMark - NextOffset)`. `NopObserver` реализует `LagObserver` как no-op, поэтому его можно встраивать.
- `StartProduce` вызывается на каждый непустой `ProduceBatch`; функция завершения получает `ProduceOutcome{Count, Failed, Err}`.
- `StartBatch` и `StartProduce` могут вернуть производный контекст (например, со span) и функцию завершения. Контекст из `StartBatch` передаётся handler'у; у producer дочерних операций с контекстом нет. `nil`-контекст или `nil`-функция заменяются безопасными значениями.
- Реализация должна быть безопасна для конкурентных вызовов (consumer вызывает observer из нескольких goroutine claim'ов).
- Паника в любом методе `Observer` или в функции завершения перехватывается и не ломает consumer/producer. Обработчик можно задать через `WithObserverPanicHandler(func(ctx context.Context, info ObserverPanicInfo))`: `info.Method` содержит имя метода, `info.Panic` — `*PanicError` со значением и stack trace. Паника внутри самого обработчика также перехватывается.
- `WithObserver(nil)` заменяется на `NopObserver`, `WithObserverPanicHandler(nil)` и `WithSaramaConfig(nil)` игнорируются. `NopObserver` можно встраивать в собственные реализации.

### Prometheus

Ядро `kafkabus` не зависит от Prometheus. Готовый адаптер лежит в отдельном модуле `contrib/prometheus` и строится поверх `Observer`.

```bash
go get github.com/s-ilyin/kafkabus/contrib/prometheus
```

```go
import (
    "github.com/prometheus/client_golang/prometheus"
    kafkabusprom "github.com/s-ilyin/kafkabus/contrib/prometheus"
)

obs, err := kafkabusprom.NewObserver(prometheus.DefaultRegisterer)
if err != nil {
    log.Fatal(err)
}
consumer, err := kafkabus.NewConsumer(cfg, handler, kafkabus.WithObserver(obs))
producer, err := kafkabus.NewProducer(producerCfg, kafkabus.WithObserver(obs))
```

Метрики consumer (namespace по умолчанию `kafkabus`, настраивается `WithNamespace`):

| Метрика | Тип | Лейблы | Описание |
|---------|-----|--------|----------|
| `kafkabus_consumers_running` | Gauge | `group_id` | Текущее число запущенных `Consumer` в группе. |
| `kafkabus_consumer_sessions_total` | Counter | `group_id` | Число сессий consumer group. |
| `kafkabus_consumer_session_duration_seconds` | Histogram | `group_id` | Длительность сессий. |
| `kafkabus_consumer_session_partitions` | Histogram | `group_id` | Число партиций, назначенных на сессию. |
| `kafkabus_consumer_batch_attempts_total` | Counter | `group_id`, `topic`, `outcome` | Попытки обработки батча: `committed`, `error`, `panic`, `other`. |
| `kafkabus_consumer_batch_duration_seconds` | Histogram | `group_id`, `topic`, `outcome` | Длительность попытки обработки, включая коммит. |
| `kafkabus_consumer_batch_size_messages` | Histogram | `group_id`, `topic` | Размер батча (наблюдается только на первой попытке). |
| `kafkabus_consumer_batch_retries_total` | Counter | `group_id`, `topic` | Повторные попытки обработки батча (`Attempt > 1`). |
| `kafkabus_consumer_committed_messages_total` | Counter | `group_id`, `topic` | Сообщения в успешно закоммиченных батчах. |
| `kafkabus_consumer_errors_total` | Counter | `group_id` | Ошибки `Consume` consumer group. |
| `kafkabus_consumer_lag_messages` | Gauge | `group_id`, `topic`, `partition` | Текущее отставание consumer по партиции в сообщениях (`HighWaterMark - NextOffset`, не меньше 0). |
| `kafkabus_consumer_last_processed_timestamp_seconds` | Gauge | — | Unix timestamp последнего успешно закоммиченного батча (обновляется при коммите). |

Метрики producer:

| Метрика | Тип | Лейблы | Описание |
|---------|-----|--------|----------|
| `kafkabus_producer_batches_total` | Counter | `outcome` | Вызовы `ProduceBatch`: `ok`, `partial`, `error`. |
| `kafkabus_producer_batch_duration_seconds` | Histogram | `outcome` | Длительность `ProduceBatch`. |
| `kafkabus_producer_batch_size_messages` | Histogram | — | Число сообщений в `ProduceBatch`. |
| `kafkabus_producer_messages_total` | Counter | `outcome` | Сообщения: `ok` и `failed`. |

Коллекторы создаются на каждый `Observer` и регистрируются в переданном реестре (или `prometheus.DefaultRegisterer` при `nil`). При ошибке регистрации ранее зарегистрированные коллекторы откатываются. Корзины гистограмм настраиваются `WithDurationBuckets`, `WithSessionDurationBuckets`, `WithBatchSizeBuckets` и `WithPartitionBuckets`. Возвращаемые `StartBatch`/`StartProduce` функции завершения идемпотентны.

В метках нет `offset`, текста ошибки и ключа сообщения; `partition` используется только в `consumer_lag_messages`, поэтому кардинальность ограничена `group_id`, `topic`, `partition` и `outcome`. Gauge `consumer_lag_messages` обновляется из `LagObserver` (адаптер реализует и `Observer`, и `LagObserver`): при старте claim, перед каждой попыткой обработки батча и после коммита. После остановки consumer последнее наблюдённое значение остаётся в реестре до перезапуска процесса или удаления серии. Gauge `consumer_last_processed_timestamp_seconds` — простой временной график без меток: значение обновляется при каждом успешном коммите батча и позволяет отслеживать свежесть обработки (`time() - kafkabus_consumer_last_processed_timestamp_seconds`).

## Ошибки

| Ошибка | Когда возвращается |
|--------|--------------------|
| `ErrInvalidConfig` | Некорректная конфигурация, опция или `sarama.Config`. |
| `ErrNilHandler` | `nil` handler в `NewConsumer`. |
| `ErrNilContext` | `nil` context в `Start`, `Stop`, `ProduceBatch`. |
| `ErrAlreadyStarted` | Повторный `Start` consumer'а. |
| `ErrStopped` | `Start` после остановки consumer'а (включая гонку с `Stop` во время запуска). |
| `ErrShutdownTimeout` | `Stop` не дождался завершения до дедлайна; обёрнут с ошибкой контекста. |
| `ErrClosed` | `ProduceBatch` на закрытом producer'е. |
| `ErrInvalidMessage` | Пустой `Topic` в сообщении `ProduceBatch`. |

Ошибки оборачиваются через `%w`, поэтому проверяйте их через `errors.Is`/`errors.As`. Паника handler'а или observer'а представлена типом `*PanicError` (`Value`, `Stack`), доступным через `errors.As`.

## Тестирование и линтер

```bash
go test -race ./...
(cd contrib/prometheus && go test -race ./...)

go vet ./...
golangci-lint run ./...
(cd contrib/prometheus && golangci-lint run ./...)
```

Unit-тесты не требуют запущенной Kafka: consumer group, сессия, claim и producer подменяются фейками; проверяются коммиты offset'ов, повторы, паники, частичные ошибки producer'а, lifecycle, ребаланс-подобные отмены и паники observer'а.

### Интеграционные тесты

Интеграционные тесты находятся в `kafkabus_test` за тегом `kafkabus_integration` и работают с реальной Kafka (KRaft). Docker-окружение для тестов лежит в `build/docker-compose.test.yml` (Kafka доступна с хоста на `127.0.0.1:9094`). Адрес брокеров задаётся через `KAFKA_BROKERS` (список через запятую), фактор репликации топиков — через `KAFKA_REPLICATION_FACTOR` (по умолчанию `1`). Без `KAFKA_BROKERS` интеграционные тесты падают с ошибкой; обычный `go test ./...` их не запускает (другой build tag), поэтому Docker не требуется.

```bash
cp .env.example .env
make integration-test

# или вручную:
docker compose -f build/docker-compose.test.yml up -d --wait
KAFKA_BROKERS=127.0.0.1:9094 go test -tags=kafkabus_integration -race -timeout 5m -run '^TestIntegration' ./kafkabus_test/
docker compose -f build/docker-compose.test.yml down

go vet -tags=kafkabus_integration ./kafkabus_test/...
golangci-lint run --build-tags=kafkabus_integration ./kafkabus_test/...
```

Интеграционный набор проверяет round-trip producer → consumer с `WaitForAll`, ключами, заголовками и timestamp (включая идемпотентного producer'а), отсутствие коммита прерванного батча и повторную доставку после рестарта, а также ребаланс consumer group при подключении и остановке второго consumer'а.

Основные команды также доступны через `Makefile`: `make compose-up`, `make compose-down`, `make test`, `make test-race`, `make integration-test`, `make vet`, `make lint`, `make clean`.
