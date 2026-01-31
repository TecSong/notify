package main

import (
	"context"
	"net/http"
	"testing"

	"github.com/google/uuid"

	"apinotify/internal/auth"
	"apinotify/internal/model"
	"apinotify/internal/store"
)

func TestJWTMiddlewareRejectsMissingToken(t *testing.T) {
	_, publicKey := newTestKeyPair(t)
	validator, err := auth.NewValidator(publicKey, "issuer", "audience")
	if err != nil {
		t.Fatalf("create validator: %v", err)
	}

	handler := validator.Middleware(handleNotify(testConfig(), &fakeStore{}, &fakeQueue{}))
	resp := performJSONRequest(t, handler, http.MethodPost, "/notify", map[string]interface{}{
		"target_url": "https://example.com",
	})
	if resp.Code != http.StatusUnauthorized {
		t.Fatalf("expected status 401, got %d", resp.Code)
	}
}

func TestJWTMiddlewareRejectsInvalidToken(t *testing.T) {
	_, publicKey := newTestKeyPair(t)
	validator, err := auth.NewValidator(publicKey, "issuer", "audience")
	if err != nil {
		t.Fatalf("create validator: %v", err)
	}

	handler := validator.Middleware(handleNotify(testConfig(), &fakeStore{}, &fakeQueue{}))
	resp := performJSONRequestWithHeaders(t, handler, http.MethodPost, "/notify", map[string]interface{}{
		"target_url": "https://example.com",
	}, map[string]string{
		"Authorization": "Bearer badtoken",
	})
	if resp.Code != http.StatusUnauthorized {
		t.Fatalf("expected status 401, got %d", resp.Code)
	}
}

func TestJWTMiddlewareRejectsWrongAudience(t *testing.T) {
	privateKey, publicKey := newTestKeyPair(t)
	validator, err := auth.NewValidator(publicKey, "issuer", "audience")
	if err != nil {
		t.Fatalf("create validator: %v", err)
	}
	token := signToken(t, privateKey, "issuer", "other-audience")

	handler := validator.Middleware(handleNotify(testConfig(), &fakeStore{}, &fakeQueue{}))
	resp := performJSONRequestWithHeaders(t, handler, http.MethodPost, "/notify", map[string]interface{}{
		"target_url": "https://example.com",
	}, map[string]string{
		"Authorization": "Bearer " + token,
	})
	if resp.Code != http.StatusUnauthorized {
		t.Fatalf("expected status 401, got %d", resp.Code)
	}
}

func TestJWTMiddlewareAllowsValidToken(t *testing.T) {
	privateKey, publicKey := newTestKeyPair(t)
	validator, err := auth.NewValidator(publicKey, "issuer", "audience")
	if err != nil {
		t.Fatalf("create validator: %v", err)
	}
	token := signToken(t, privateKey, "issuer", "audience")

	requestID := uuid.New()
	store := &fakeStore{
		createRequestFn: func(ctx context.Context, params store.CreateRequestParams) (model.NotificationRequest, bool, error) {
			return model.NotificationRequest{ID: requestID, Status: model.StatusPending}, true, nil
		},
	}
	queue := &fakeQueue{}

	handler := validator.Middleware(handleNotify(testConfig(), store, queue))
	resp := performJSONRequestWithHeaders(t, handler, http.MethodPost, "/notify", map[string]interface{}{
		"target_url": "https://example.com",
	}, map[string]string{
		"Authorization": "Bearer " + token,
	})
	if resp.Code != http.StatusAccepted {
		t.Fatalf("expected status 202, got %d", resp.Code)
	}
	if !queue.enqueueCalled {
		t.Fatalf("expected queue enqueue")
	}
}
