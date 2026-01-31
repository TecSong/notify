package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	HTTPAddr string

	DatabaseURL string
	RedisURL    string

	QueueStream     string
	QueueGroup      string
	QueueConsumer   string
	QueueMaxBacklog int64
	QueueReadCount  int64
	RetrySweepBatch int

	JWTPublicKey string
	JWTIssuer    string
	JWTAudience  string

	RequestTimeoutDefault time.Duration
	MaxRetriesDefault     int

	WorkerConcurrency  int
	WorkerReadBlock    time.Duration
	RetrySweepInterval time.Duration
	RetryBaseDelay     time.Duration
	RetryMaxDelay      time.Duration

	HTTPReadTimeout  time.Duration
	HTTPWriteTimeout time.Duration
	HTTPIdleTimeout  time.Duration
}

func loadDotEnv() {
	if root, ok := findProjectRoot(); ok {
		fmt.Println("Loading .env file from", filepath.Join(root, ".env"))
		err := godotenv.Load(filepath.Join(root, ".env"))
		if err != nil {
			fmt.Println("Error loading .env file:", err)
			os.Exit(1)
		}
		return
	}
	_ = godotenv.Load()
}

func findProjectRoot() (string, bool) {
	dir, err := os.Getwd()
	if err != nil {
		return "", false
	}

	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, true
		} else if err != nil && !os.IsNotExist(err) {
			return "", false
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}

func Load() (Config, error) {
	loadDotEnv()
	fmt.Println("DATABASE_URL", os.Getenv("DATABASE_URL"))
	cfg := Config{}

	cfg.HTTPAddr = getEnv("HTTP_ADDR", ":8080")

	cfg.DatabaseURL = os.Getenv("DATABASE_URL")
	if cfg.DatabaseURL == "" {
		return cfg, fmt.Errorf("DATABASE_URL is required")
	}

	cfg.RedisURL = os.Getenv("REDIS_URL")
	if cfg.RedisURL == "" {
		return cfg, fmt.Errorf("REDIS_URL is required")
	}

	cfg.QueueStream = getEnv("QUEUE_STREAM", "notify_stream")
	cfg.QueueGroup = getEnv("QUEUE_GROUP", "notify_group")
	cfg.QueueConsumer = getEnv("QUEUE_CONSUMER", "notify_consumer")
	cfg.QueueMaxBacklog = int64(getEnvInt("QUEUE_MAX_BACKLOG", 0))
	cfg.QueueReadCount = int64(getEnvInt("QUEUE_READ_COUNT", 1))
	cfg.RetrySweepBatch = getEnvInt("RETRY_SWEEP_BATCH", 100)

	cfg.JWTPublicKey = os.Getenv("JWT_PUBLIC_KEY")
	if cfg.JWTPublicKey == "" {
		return cfg, fmt.Errorf("JWT_PUBLIC_KEY is required")
	}

	cfg.JWTIssuer = os.Getenv("JWT_ISSUER")
	cfg.JWTAudience = os.Getenv("JWT_AUDIENCE")

	cfg.RequestTimeoutDefault = time.Duration(getEnvInt("REQUEST_TIMEOUT_DEFAULT_MS", 5000)) * time.Millisecond
	cfg.MaxRetriesDefault = getEnvInt("MAX_RETRIES_DEFAULT", 3)

	cfg.WorkerConcurrency = getEnvInt("WORKER_CONCURRENCY", 4)
	cfg.WorkerReadBlock = time.Duration(getEnvInt("WORKER_READ_BLOCK_MS", 5000)) * time.Millisecond
	cfg.RetrySweepInterval = time.Duration(getEnvInt("RETRY_SWEEP_INTERVAL_MS", 1000)) * time.Millisecond
	cfg.RetryBaseDelay = time.Duration(getEnvInt("RETRY_BASE_DELAY_MS", 500)) * time.Millisecond
	cfg.RetryMaxDelay = time.Duration(getEnvInt("RETRY_MAX_DELAY_MS", 30000)) * time.Millisecond

	cfg.HTTPReadTimeout = time.Duration(getEnvInt("HTTP_READ_TIMEOUT_MS", 5000)) * time.Millisecond
	cfg.HTTPWriteTimeout = time.Duration(getEnvInt("HTTP_WRITE_TIMEOUT_MS", 10000)) * time.Millisecond
	cfg.HTTPIdleTimeout = time.Duration(getEnvInt("HTTP_IDLE_TIMEOUT_MS", 60000)) * time.Millisecond

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}
