package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"apinotify/internal/config"
	"apinotify/internal/model"
	"apinotify/internal/queue"
	"apinotify/internal/store"
)

type fakeStore struct {
	getByIdempotencyFn func(ctx context.Context, key string) (model.NotificationRequest, error)
	createRequestFn    func(ctx context.Context, params store.CreateRequestParams) (model.NotificationRequest, bool, error)
	updateQueuedAtFn   func(ctx context.Context, id uuid.UUID, queuedAt time.Time) error
	getRequestFn       func(ctx context.Context, id uuid.UUID) (model.NotificationRequest, error)

	createParams         []store.CreateRequestParams
	updateQueuedAtCalled bool
	updateQueuedAtID     uuid.UUID
}

func (f *fakeStore) GetByIdempotency(ctx context.Context, key string) (model.NotificationRequest, error) {
	if f.getByIdempotencyFn != nil {
		return f.getByIdempotencyFn(ctx, key)
	}
	return model.NotificationRequest{}, store.ErrNotFound
}

func (f *fakeStore) CreateRequest(ctx context.Context, params store.CreateRequestParams) (model.NotificationRequest, bool, error) {
	f.createParams = append(f.createParams, params)
	if f.createRequestFn != nil {
		return f.createRequestFn(ctx, params)
	}
	return model.NotificationRequest{}, false, nil
}

func (f *fakeStore) UpdateQueuedAt(ctx context.Context, id uuid.UUID, queuedAt time.Time) error {
	f.updateQueuedAtCalled = true
	f.updateQueuedAtID = id
	if f.updateQueuedAtFn != nil {
		return f.updateQueuedAtFn(ctx, id, queuedAt)
	}
	return nil
}

func (f *fakeStore) GetRequest(ctx context.Context, id uuid.UUID) (model.NotificationRequest, error) {
	if f.getRequestFn != nil {
		return f.getRequestFn(ctx, id)
	}
	return model.NotificationRequest{}, store.ErrNotFound
}

type fakeQueue struct {
	isBackpressuredFn func(ctx context.Context) (bool, queue.BacklogInfo, error)
	enqueueFn         func(ctx context.Context, requestID string) error

	enqueueCalled bool
	enqueuedID    string
}

func (f *fakeQueue) IsBackpressured(ctx context.Context) (bool, queue.BacklogInfo, error) {
	if f.isBackpressuredFn != nil {
		return f.isBackpressuredFn(ctx)
	}
	return false, queue.BacklogInfo{}, nil
}

func (f *fakeQueue) Enqueue(ctx context.Context, requestID string) error {
	f.enqueueCalled = true
	f.enqueuedID = requestID
	if f.enqueueFn != nil {
		return f.enqueueFn(ctx, requestID)
	}
	return nil
}

func testConfig() config.Config {
	return config.Config{
		RequestTimeoutDefault: 5 * time.Second,
		MaxRetriesDefault:     3,
		QueueMaxBacklog:       5,
	}
}

func performJSONRequest(t *testing.T, handler http.Handler, method, path string, body interface{}) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func performStatusRequest(handler http.Handler, id string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/notify/"+id, nil)
	routeCtx := chi.NewRouteContext()
	routeCtx.URLParams.Add("id", id)
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func decodeJSON(t *testing.T, rec *httptest.ResponseRecorder, dst interface{}) {
	t.Helper()
	if err := json.NewDecoder(rec.Body).Decode(dst); err != nil {
		t.Fatalf("decode response: %v", err)
	}
}

func TestHandleNotifyMissingTargetURL(t *testing.T) {
	cfg := testConfig()
	store := &fakeStore{}
	queue := &fakeQueue{}

	handler := handleNotify(cfg, store, queue)
	resp := performJSONRequest(t, handler, http.MethodPost, "/notify", map[string]interface{}{})
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", resp.Code)
	}
	var body errorResponse
	decodeJSON(t, resp, &body)
	if body.Error != "invalid_request" || body.Message != "target_url is required" {
		t.Fatalf("unexpected error response: %+v", body)
	}
}

func TestHandleNotifyInvalidURL(t *testing.T) {
	cfg := testConfig()
	handler := handleNotify(cfg, &fakeStore{}, &fakeQueue{})
	resp := performJSONRequest(t, handler, http.MethodPost, "/notify", map[string]interface{}{
		"target_url": "not-a-url",
	})
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", resp.Code)
	}
	var body errorResponse
	decodeJSON(t, resp, &body)
	if body.Message != "target_url is invalid" {
		t.Fatalf("unexpected error response: %+v", body)
	}
}

func TestHandleNotifyInvalidMethod(t *testing.T) {
	cfg := testConfig()
	handler := handleNotify(cfg, &fakeStore{}, &fakeQueue{})
	resp := performJSONRequest(t, handler, http.MethodPost, "/notify", map[string]interface{}{
		"target_url": "https://example.com",
		"method":     "TRACE",
	})
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", resp.Code)
	}
	var body errorResponse
	decodeJSON(t, resp, &body)
	if body.Message != "method is not allowed" {
		t.Fatalf("unexpected error response: %+v", body)
	}
}

func TestHandleNotifyBackpressure(t *testing.T) {
	cfg := testConfig()
	store := &fakeStore{}
	queue := &fakeQueue{
		isBackpressuredFn: func(ctx context.Context) (bool, queue.BacklogInfo, error) {
			return true, queue.BacklogInfo{Total: 10}, nil
		},
	}

	handler := handleNotify(cfg, store, queue)
	resp := performJSONRequest(t, handler, http.MethodPost, "/notify", map[string]interface{}{
		"target_url": "https://example.com",
	})
	if resp.Code != http.StatusTooManyRequests {
		t.Fatalf("expected status 429, got %d", resp.Code)
	}
	if retryAfter := resp.Header().Get("Retry-After"); retryAfter != "1" {
		t.Fatalf("expected Retry-After header to be 1, got %q", retryAfter)
	}
	var body backpressureResponse
	decodeJSON(t, resp, &body)
	if body.Backlog != 10 || body.MaxBacklog != cfg.QueueMaxBacklog {
		t.Fatalf("unexpected backpressure response: %+v", body)
	}
}

func TestHandleNotifyIdempotencyHit(t *testing.T) {
	cfg := testConfig()
	existingID := uuid.New()
	store := &fakeStore{
		getByIdempotencyFn: func(ctx context.Context, key string) (model.NotificationRequest, error) {
			return model.NotificationRequest{ID: existingID, Status: model.StatusPending}, nil
		},
	}
	queue := &fakeQueue{
		isBackpressuredFn: func(ctx context.Context) (bool, queue.BacklogInfo, error) {
			t.Fatalf("IsBackpressured should not be called")
			return false, queue.BacklogInfo{}, nil
		},
	}

	handler := handleNotify(cfg, store, queue)
	resp := performJSONRequest(t, handler, http.MethodPost, "/notify", map[string]interface{}{
		"target_url":      "https://example.com",
		"idempotency_key": "abc123",
	})
	if resp.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.Code)
	}
	var body notifyResponse
	decodeJSON(t, resp, &body)
	if body.RequestID != existingID.String() || body.Status != model.StatusPending {
		t.Fatalf("unexpected notify response: %+v", body)
	}
}

func TestHandleNotifyDefaultsAndEnqueue(t *testing.T) {
	cfg := testConfig()
	requestID := uuid.New()
	store := &fakeStore{
		createRequestFn: func(ctx context.Context, params store.CreateRequestParams) (model.NotificationRequest, bool, error) {
			return model.NotificationRequest{ID: requestID, Status: model.StatusPending}, true, nil
		},
	}
	queue := &fakeQueue{}

	handler := handleNotify(cfg, store, queue)
	resp := performJSONRequest(t, handler, http.MethodPost, "/notify", map[string]interface{}{
		"target_url": "https://example.com",
	})
	if resp.Code != http.StatusAccepted {
		t.Fatalf("expected status 202, got %d", resp.Code)
	}
	if len(store.createParams) != 1 {
		t.Fatalf("expected CreateRequest to be called once")
	}
	params := store.createParams[0]
	if params.Method != http.MethodPost {
		t.Fatalf("expected default method POST, got %q", params.Method)
	}
	if params.TimeoutMS != int(cfg.RequestTimeoutDefault.Milliseconds()) {
		t.Fatalf("expected default timeout %d, got %d", cfg.RequestTimeoutDefault.Milliseconds(), params.TimeoutMS)
	}
	if params.MaxRetries != cfg.MaxRetriesDefault {
		t.Fatalf("expected default max retries %d, got %d", cfg.MaxRetriesDefault, params.MaxRetries)
	}
	if !queue.enqueueCalled || queue.enqueuedID != requestID.String() {
		t.Fatalf("expected enqueue with request id %s", requestID)
	}
	if !store.updateQueuedAtCalled || store.updateQueuedAtID != requestID {
		t.Fatalf("expected UpdateQueuedAt to be called for %s", requestID)
	}
	var body notifyResponse
	decodeJSON(t, resp, &body)
	if body.RequestID != requestID.String() || body.Status != model.StatusPending {
		t.Fatalf("unexpected notify response: %+v", body)
	}
}

func TestHandleStatusInvalidUUID(t *testing.T) {
	handler := handleStatus(&fakeStore{})
	resp := performStatusRequest(handler, "bad-uuid")
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", resp.Code)
	}
}

func TestHandleStatusNotFound(t *testing.T) {
	store := &fakeStore{
		getRequestFn: func(ctx context.Context, id uuid.UUID) (model.NotificationRequest, error) {
			return model.NotificationRequest{}, store.ErrNotFound
		},
	}
	handler := handleStatus(store)
	resp := performStatusRequest(handler, uuid.New().String())
	if resp.Code != http.StatusNotFound {
		t.Fatalf("expected status 404, got %d", resp.Code)
	}
}

func TestHandleStatusSuccess(t *testing.T) {
	now := time.Now().UTC()
	lastErr := "oops"
	requestID := uuid.New()
	store := &fakeStore{
		getRequestFn: func(ctx context.Context, id uuid.UUID) (model.NotificationRequest, error) {
			return model.NotificationRequest{
				ID:          requestID,
				Status:      model.StatusFailed,
				Attempts:    2,
				MaxRetries:  5,
				LastError:   &lastErr,
				NextRetryAt: &now,
				CreatedAt:   now.Add(-time.Minute),
				UpdatedAt:   now,
			}, nil
		},
	}

	handler := handleStatus(store)
	resp := performStatusRequest(handler, requestID.String())
	if resp.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.Code)
	}
	var body statusResponse
	decodeJSON(t, resp, &body)
	if body.RequestID != requestID.String() || body.Status != model.StatusFailed {
		t.Fatalf("unexpected status response: %+v", body)
	}
	if body.Attempts != 2 || body.MaxRetries != 5 {
		t.Fatalf("unexpected attempts or max retries: %+v", body)
	}
	if body.LastError == nil || *body.LastError != lastErr {
		t.Fatalf("expected last error to be %q", lastErr)
	}
	if body.NextRetryAt == nil || !body.NextRetryAt.Equal(now) {
		t.Fatalf("unexpected next retry time")
	}
}
