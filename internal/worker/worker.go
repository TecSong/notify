package worker

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"

	"apinotify/internal/dispatcher"
	"apinotify/internal/queue"
	"apinotify/internal/store"
)

type Worker struct {
	Store              *store.Store
	Queue              *queue.StreamQueue
	Dispatcher         *dispatcher.Dispatcher
	ConsumerName       string
	Concurrency        int
	ReadBlock          time.Duration
	RetrySweepInterval time.Duration
	RetrySweepBatch    int
	RetryBaseDelay     time.Duration
	RetryMaxDelay      time.Duration
	Logger             *log.Logger
}

func (w *Worker) Run(ctx context.Context) error {
	if w.Logger == nil {
		w.Logger = log.Default()
	}
	rand.Seed(time.Now().UnixNano())
	if w.Concurrency <= 0 {
		w.Concurrency = 1
	}
	if w.Queue.ReadCount <= 0 {
		w.Queue.ReadCount = 1
	}
	group, ctx := errgroup.WithContext(ctx)

	for i := 0; i < w.Concurrency; i++ {
		consumer := fmt.Sprintf("%s-%d", w.ConsumerName, i)
		group.Go(func() error {
			return w.consumeLoop(ctx, consumer)
		})
	}

	group.Go(func() error {
		return w.retrySweepLoop(ctx)
	})

	return group.Wait()
}

func (w *Worker) consumeLoop(ctx context.Context, consumer string) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		streams, err := w.Queue.Client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    w.Queue.Group,
			Consumer: consumer,
			Streams:  []string{w.Queue.Stream, ">"},
			Count:    w.Queue.ReadCount,
			Block:    w.ReadBlock,
		}).Result()

		if err != nil {
			if err == redis.Nil {
				continue
			}
			w.Logger.Printf("xreadgroup error: %v", err)
			continue
		}

		for _, stream := range streams {
			for _, message := range stream.Messages {
				if err := w.handleMessage(ctx, message); err != nil {
					w.Logger.Printf("handle message %s error: %v", message.ID, err)
				}
			}
		}
	}
}

func (w *Worker) handleMessage(ctx context.Context, message redis.XMessage) error {
	requestID, err := extractRequestID(message.Values)
	if err != nil {
		return w.ackMessage(ctx, message)
	}

	id, err := uuid.Parse(requestID)
	if err != nil {
		return w.ackMessage(ctx, message)
	}

	req, ok, err := w.Store.MarkProcessing(ctx, id)
	if err != nil {
		return err
	}
	if !ok {
		return w.ackMessage(ctx, message)
	}

	statusCode, err := w.Dispatcher.Send(ctx, dispatcher.DispatchRequest{
		TargetURL: req.TargetURL,
		Method:    req.Method,
		Headers:   req.Headers,
		Body:      req.Body,
		Timeout:   time.Duration(req.TimeoutMS) * time.Millisecond,
	})
	if err == nil {
		if err := w.Store.MarkSuccess(ctx, id); err != nil {
			return err
		}
		return w.ackMessage(ctx, message)
	}

	attempts := req.Attempts + 1
	lastError := fmt.Sprintf("dispatch failed (status=%d): %v", statusCode, err)

	if attempts >= req.MaxRetries {
		if err := w.Store.MarkFailed(ctx, id, attempts, lastError); err != nil {
			return err
		}
		return w.ackMessage(ctx, message)
	}

	backoff := computeBackoff(w.RetryBaseDelay, w.RetryMaxDelay, attempts)
	nextRetryAt := time.Now().UTC().Add(backoff)
	if err := w.Store.MarkRetry(ctx, id, attempts, nextRetryAt, lastError); err != nil {
		return err
	}

	if nextRetryAt.Before(time.Now().UTC()) || nextRetryAt.Equal(time.Now().UTC()) {
		if err := w.Queue.Enqueue(ctx, id.String()); err == nil {
			_ = w.Store.UpdateQueuedAt(ctx, id, time.Now().UTC())
		}
	}

	return w.ackMessage(ctx, message)
}

func (w *Worker) retrySweepLoop(ctx context.Context) error {
	if w.RetrySweepInterval <= 0 {
		return nil
	}
	ticker := time.NewTicker(w.RetrySweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			ids, err := w.Store.ListDueRetries(ctx, w.RetrySweepBatch)
			if err != nil {
				w.Logger.Printf("retry sweep error: %v", err)
				continue
			}
			for _, id := range ids {
				if err := w.Queue.Enqueue(ctx, id.String()); err != nil {
					w.Logger.Printf("retry enqueue %s error: %v", id, err)
					continue
				}
				if err := w.Store.UpdateQueuedAt(ctx, id, time.Now().UTC()); err != nil {
					w.Logger.Printf("update queued_at %s error: %v", id, err)
				}
			}
		}
	}
}

func (w *Worker) ackMessage(ctx context.Context, message redis.XMessage) error {
	return w.Queue.Client.XAck(ctx, w.Queue.Stream, w.Queue.Group, message.ID).Err()
}

func extractRequestID(values map[string]interface{}) (string, error) {
	value, ok := values["request_id"]
	if !ok {
		return "", fmt.Errorf("request_id missing")
	}
	switch typed := value.(type) {
	case string:
		return typed, nil
	case []byte:
		return string(typed), nil
	default:
		return "", fmt.Errorf("request_id invalid")
	}
}

func computeBackoff(base time.Duration, max time.Duration, attempt int) time.Duration {
	if attempt <= 1 {
		return addJitter(base)
	}
	backoff := base
	for i := 1; i < attempt; i++ {
		backoff *= 2
		if backoff >= max {
			backoff = max
			break
		}
	}
	return addJitter(backoff)
}

func addJitter(duration time.Duration) time.Duration {
	if duration <= 0 {
		return duration
	}
	jitterRange := duration / 5
	if jitterRange <= 0 {
		return duration
	}
	jitter := time.Duration(rand.Int63n(int64(jitterRange))) - jitterRange/2
	return duration + jitter
}
