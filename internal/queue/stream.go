package queue

import (
	"context"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type StreamQueue struct {
	Client     *redis.Client
	Stream     string
	Group      string
	MaxBacklog int64
	ReadCount  int64
}

type BacklogInfo struct {
	Pending int64
	Lag     int64
	Total   int64
}

func (q *StreamQueue) EnsureGroup(ctx context.Context) error {
	err := q.Client.XGroupCreateMkStream(ctx, q.Stream, q.Group, "0").Err()
	if err == nil {
		return nil
	}
	if strings.Contains(err.Error(), "BUSYGROUP") {
		return nil
	}
	return err
}

func (q *StreamQueue) Enqueue(ctx context.Context, requestID string) error {
	_, err := q.Client.XAdd(ctx, &redis.XAddArgs{
		Stream: q.Stream,
		Values: map[string]interface{}{
			"request_id":  requestID,
			"enqueued_at": time.Now().UTC().Format(time.RFC3339Nano),
		},
	}).Result()
	return err
}

func (q *StreamQueue) Backlog(ctx context.Context) (BacklogInfo, error) {
	groups, err := q.Client.XInfoGroups(ctx, q.Stream).Result()
	if err != nil {
		if strings.Contains(err.Error(), "no such key") {
			return BacklogInfo{}, nil
		}
		return BacklogInfo{}, err
	}

	for _, group := range groups {
		if group.Name == q.Group {
			lag := group.Lag
			if lag < 0 {
				lag = 0
			}
			total := group.Pending + lag
			return BacklogInfo{
				Pending: group.Pending,
				Lag:     lag,
				Total:   total,
			}, nil
		}
	}

	return BacklogInfo{}, nil
}

func (q *StreamQueue) IsBackpressured(ctx context.Context) (bool, BacklogInfo, error) {
	if q.MaxBacklog <= 0 {
		return false, BacklogInfo{}, nil
	}
	info, err := q.Backlog(ctx)
	if err != nil {
		return false, BacklogInfo{}, err
	}
	return info.Total >= q.MaxBacklog, info, nil
}
