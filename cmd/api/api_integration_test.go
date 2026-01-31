package main

import (
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"apinotify/internal/auth"
	"apinotify/internal/model"
	"apinotify/internal/queue"
	"apinotify/internal/store"
)

func TestAPIIntegrationNotifyAndStatus(t *testing.T) {
	if os.Getenv("INTEGRATION_TESTS") == "" {
		t.Skip("set INTEGRATION_TESTS=1 to run integration tests")
	}
	dbURL := os.Getenv("DATABASE_URL")
	redisURL := os.Getenv("REDIS_URL")
	if dbURL == "" || redisURL == "" {
		t.Skip("DATABASE_URL and REDIS_URL must be set for integration tests")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect database: %v", err)
	}
	defer pool.Close()

	requestStore := store.New(pool)
	if err := requestStore.EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	if _, err := pool.Exec(ctx, "TRUNCATE notification_requests"); err != nil {
		t.Fatalf("truncate requests: %v", err)
	}

	redisOpts, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatalf("parse redis url: %v", err)
	}
	redisClient := redis.NewClient(redisOpts)
	defer redisClient.Close()

	streamName := "notify_stream_test_" + uuid.NewString()
	groupName := "notify_group_test_" + uuid.NewString()
	streamQueue := &queue.StreamQueue{
		Client:     redisClient,
		Stream:     streamName,
		Group:      groupName,
		MaxBacklog: 0,
		ReadCount:  1,
	}
	if err := streamQueue.EnsureGroup(ctx); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	defer redisClient.Del(ctx, streamName)

	privateKey, publicKey := newTestKeyPair(t)
	issuer := "test-issuer"
	audience := "test-audience"
	validator, err := auth.NewValidator(publicKey, issuer, audience)
	if err != nil {
		t.Fatalf("create validator: %v", err)
	}
	token := signToken(t, privateKey, issuer, audience)

	cfg := testConfig()
	cfg.QueueMaxBacklog = 0

	router := chi.NewRouter()
	router.Use(validator.Middleware)
	router.Post("/notify", handleNotify(cfg, requestStore, streamQueue))
	router.Get("/notify/{id}", handleStatus(requestStore))

	notifyResp := performJSONRequestWithHeaders(t, router, http.MethodPost, "/notify", map[string]interface{}{
		"target_url": "https://example.com",
	}, map[string]string{
		"Authorization": "Bearer " + token,
	})
	if notifyResp.Code != http.StatusAccepted {
		t.Fatalf("expected status 202, got %d", notifyResp.Code)
	}
	var notifyBody notifyResponse
	decodeJSON(t, notifyResp, &notifyBody)
	if notifyBody.RequestID == "" || notifyBody.Status != model.StatusPending {
		t.Fatalf("unexpected notify response: %+v", notifyBody)
	}

	reqID, err := uuid.Parse(notifyBody.RequestID)
	if err != nil {
		t.Fatalf("parse request id: %v", err)
	}
	stored, err := requestStore.GetRequest(ctx, reqID)
	if err != nil {
		t.Fatalf("load request: %v", err)
	}
	if stored.Status != model.StatusPending {
		t.Fatalf("unexpected status in db: %s", stored.Status)
	}
	if stored.QueuedAt == nil {
		t.Fatalf("expected queued_at to be set")
	}

	statusResp := performJSONRequestWithHeaders(t, router, http.MethodGet, "/notify/"+notifyBody.RequestID, nil, map[string]string{
		"Authorization": "Bearer " + token,
	})
	if statusResp.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", statusResp.Code)
	}
	var statusBody statusResponse
	decodeJSON(t, statusResp, &statusBody)
	if statusBody.RequestID != notifyBody.RequestID || statusBody.Status != model.StatusPending {
		t.Fatalf("unexpected status response: %+v", statusBody)
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	entries, err := redisClient.XRange(ctx, streamName, "-", "+").Result()
	if err != nil {
		t.Fatalf("read stream: %v", err)
	}
	if len(entries) == 0 {
		t.Fatalf("expected redis stream to have entries")
	}
	found := false
	for _, entry := range entries {
		if id, ok := entry.Values["request_id"]; ok && id == notifyBody.RequestID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected redis stream to contain request id %s", notifyBody.RequestID)
	}
}
