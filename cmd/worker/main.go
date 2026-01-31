package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"apinotify/internal/config"
	"apinotify/internal/dispatcher"
	"apinotify/internal/queue"
	"apinotify/internal/store"
	"apinotify/internal/worker"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbPool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("database connection error: %v", err)
	}
	defer dbPool.Close()

	redisOpts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		log.Fatalf("redis url error: %v", err)
	}
	redisClient := redis.NewClient(redisOpts)
	defer redisClient.Close()

	requestStore := store.New(dbPool)
	if err := requestStore.EnsureSchema(ctx); err != nil {
		log.Fatalf("schema error: %v", err)
	}

	streamQueue := &queue.StreamQueue{
		Client:     redisClient,
		Stream:     cfg.QueueStream,
		Group:      cfg.QueueGroup,
		MaxBacklog: cfg.QueueMaxBacklog,
		ReadCount:  cfg.QueueReadCount,
	}
	if err := streamQueue.EnsureGroup(ctx); err != nil {
		log.Fatalf("queue group error: %v", err)
	}

	workerRunner := &worker.Worker{
		Store:              requestStore,
		Queue:              streamQueue,
		Dispatcher:         dispatcher.New(),
		ConsumerName:       cfg.QueueConsumer,
		Concurrency:        cfg.WorkerConcurrency,
		ReadBlock:          cfg.WorkerReadBlock,
		RetrySweepInterval: cfg.RetrySweepInterval,
		RetrySweepBatch:    cfg.RetrySweepBatch,
		RetryBaseDelay:     cfg.RetryBaseDelay,
		RetryMaxDelay:      cfg.RetryMaxDelay,
	}

	log.Printf("worker started (concurrency=%d)", cfg.WorkerConcurrency)
	if err := workerRunner.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("worker error: %v", err)
	}
}
