package kafkabus

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

type groupHandler struct {
	cfg      ConsumerConfig
	handler  Handler
	observer *observerRuntime

	sessionMu      sync.Mutex
	sessionStarted time.Time
	sessionClaims  map[string][]int32
}

func (h *groupHandler) Setup(session sarama.ConsumerGroupSession) error {
	claims := copyClaims(session.Claims())
	h.sessionMu.Lock()
	h.sessionStarted = time.Now()
	h.sessionClaims = claims
	h.sessionMu.Unlock()

	h.observer.startSession(session.Context(), SessionInfo{
		GroupID: h.cfg.GroupID,
		Claims:  copyClaims(claims),
	})
	return nil
}

func (h *groupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	h.sessionMu.Lock()
	started := h.sessionStarted
	claims := h.sessionClaims
	h.sessionStarted = time.Time{}
	h.sessionClaims = nil
	h.sessionMu.Unlock()

	var duration time.Duration
	if !started.IsZero() {
		duration = time.Since(started)
	}
	h.observer.endSession(context.WithoutCancel(session.Context()), SessionInfo{
		GroupID:  h.cfg.GroupID,
		Claims:   copyClaims(claims),
		Duration: duration,
	})
	return nil
}

func copyClaims(claims map[string][]int32) map[string][]int32 {
	if len(claims) == 0 {
		return nil
	}
	copied := make(map[string][]int32, len(claims))
	for topic, partitions := range claims {
		copied[topic] = append([]int32(nil), partitions...)
	}
	return copied
}

func (h *groupHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	h.observeLag(session, claim, claim.InitialOffset())

	var batch []*sarama.ConsumerMessage
	ticker := time.NewTicker(h.cfg.BatchFlushTimeout)
	defer ticker.Stop()

	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				// Необработанный остаток батча не коммитится и будет
				// перечитан новым владельцем партиции.
				return nil
			}
			if msg == nil {
				continue
			}
			batch = append(batch, msg)
			if len(batch) < h.cfg.BatchSize {
				continue
			}
		case <-ticker.C:
			if len(batch) == 0 {
				continue
			}
		case <-session.Context().Done():
			return nil
		}
		if !h.flushBatch(session, claim, batch) {
			return nil
		}
		batch = nil
	}
}

// flushBatch обрабатывает батч с повторами до успеха или отмены сессии.
// Возвращает false, если сессия завершилась и батч не обработан.
// Необработанные сообщения не отмечаются и не коммитятся, поэтому будут
// перечитаны после ребаланса или перезапуска.
func (h *groupHandler) flushBatch(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
	batch []*sarama.ConsumerMessage,
) bool {
	backoff := h.cfg.RetryBackoff
	attempt := 1
	for {
		h.observeLag(session, claim, batch[0].Offset)
		err := h.processBatch(session, batch, attempt)
		if err == nil {
			if session.Context().Err() != nil {
				return false
			}
			h.observeLag(session, claim, batch[len(batch)-1].Offset+1)
			return true
		}
		if session.Context().Err() != nil {
			return false
		}
		if !sleepContext(session.Context(), backoff) {
			return false
		}
		backoff = nextBackoff(backoff, h.cfg.MaxRetryBackoff)
		attempt++
	}
}

func (h *groupHandler) observeLag(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
	nextOffset int64,
) {
	highWaterMark := claim.HighWaterMarkOffset()
	if nextOffset < 0 || highWaterMark < 0 {
		return
	}
	lag := max(highWaterMark-nextOffset, int64(0))
	h.observer.partitionLag(session.Context(), PartitionLagInfo{
		GroupID:       h.cfg.GroupID,
		Topic:         claim.Topic(),
		Partition:     claim.Partition(),
		NextOffset:    nextOffset,
		HighWaterMark: highWaterMark,
		Lag:           lag,
	})
}

func (h *groupHandler) processBatch(
	session sarama.ConsumerGroupSession,
	raw []*sarama.ConsumerMessage,
	attempt int,
) error {
	if err := session.Context().Err(); err != nil {
		return fmt.Errorf("kafkabus: session done: %w", err)
	}
	first := raw[0]
	last := raw[len(raw)-1]
	ctx := session.Context()
	var cancel context.CancelFunc
	if h.cfg.BatchProcessingTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, h.cfg.BatchProcessingTimeout)
		defer cancel()
	}

	info := BatchInfo{
		GroupID:     h.cfg.GroupID,
		Topic:       first.Topic,
		Partition:   first.Partition,
		FirstOffset: first.Offset,
		LastOffset:  last.Offset,
		Count:       len(raw),
		Attempt:     attempt,
	}
	batchCtx, finish := h.observer.startBatch(ctx, info)
	err := invokeBatchHandler(batchCtx, h.handler, convertMessages(raw))
	if err != nil {
		finish(BatchResult{Err: err})
		if session.Context().Err() != nil {
			return nil
		}
		return err
	}
	// Если истёк BatchProcessingTimeout, результат обработки
	// неоднозначен: батч не коммитим и повторим попытку.
	if ctxErr := ctx.Err(); ctxErr != nil {
		wrapped := fmt.Errorf("kafkabus: batch context: %w", ctxErr)
		finish(BatchResult{Err: wrapped})
		if session.Context().Err() != nil {
			return nil
		}
		return wrapped
	}

	for _, msg := range raw {
		session.MarkMessage(msg, "")
	}
	session.Commit()
	finish(BatchResult{Committed: true})
	return nil
}

func invokeBatchHandler(ctx context.Context, handler Handler, messages []Message) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = newPanicError(recovered)
		}
	}()
	if err = handler.HandleBatch(ctx, messages); err != nil {
		return fmt.Errorf("kafkabus: handler: %w", err)
	}
	return nil
}

func convertMessages(raw []*sarama.ConsumerMessage) []Message {
	result := make([]Message, len(raw))
	for i, msg := range raw {
		if msg == nil {
			continue
		}
		headers := make([]Header, len(msg.Headers))
		for j, header := range msg.Headers {
			headers[j] = Header{
				Key:   string(header.Key),
				Value: bytes.Clone(header.Value),
			}
		}
		result[i] = Message{
			Topic:     msg.Topic,
			Key:       bytes.Clone(msg.Key),
			Value:     bytes.Clone(msg.Value),
			Headers:   headers,
			Timestamp: msg.Timestamp,
			Partition: msg.Partition,
			Offset:    msg.Offset,
		}
	}
	return result
}
