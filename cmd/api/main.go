package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"apinotify/internal/auth"
	"apinotify/internal/config"
	"apinotify/internal/model"
	"apinotify/internal/queue"
	"apinotify/internal/store"
)

type notifyRequest struct {
	TargetURL      string            `json:"target_url"`
	Method         string            `json:"method"`
	Headers        map[string]string `json:"headers"`
	Body           json.RawMessage   `json:"body"`
	TimeoutMS      int               `json:"timeout_ms"`
	MaxRetries     int               `json:"max_retries"`
	IdempotencyKey string            `json:"idempotency_key"`
}

type notifyResponse struct {
	RequestID string `json:"request_id"`
	Status    string `json:"status"`
}

type statusResponse struct {
	RequestID   string     `json:"request_id"`
	Status      string     `json:"status"`
	Attempts    int        `json:"attempts"`
	MaxRetries  int        `json:"max_retries"`
	LastError   *string    `json:"last_error,omitempty"`
	NextRetryAt *time.Time `json:"next_retry_at,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

type errorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

type backpressureResponse struct {
	Error      string `json:"error"`
	Message    string `json:"message"`
	Backlog    int64  `json:"backlog"`
	MaxBacklog int64  `json:"max_backlog"`
}

type requestStore interface {
	GetByIdempotency(ctx context.Context, key string) (model.NotificationRequest, error)
	CreateRequest(ctx context.Context, params store.CreateRequestParams) (model.NotificationRequest, bool, error)
	UpdateQueuedAt(ctx context.Context, id uuid.UUID, queuedAt time.Time) error
	GetRequest(ctx context.Context, id uuid.UUID) (model.NotificationRequest, error)
}

type streamQueue interface {
	IsBackpressured(ctx context.Context) (bool, queue.BacklogInfo, error)
	Enqueue(ctx context.Context, requestID string) error
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	ctx := context.Background()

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

	validator, err := auth.NewValidator(cfg.JWTPublicKey, cfg.JWTIssuer, cfg.JWTAudience)
	if err != nil {
		log.Fatalf("jwt error: %v", err)
	}

	router := chi.NewRouter()
	router.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	router.Route("/", func(r chi.Router) {
		r.Use(validator.Middleware)
		r.Post("/notify", handleNotify(cfg, requestStore, streamQueue))
		r.Get("/notify/{id}", handleStatus(requestStore))
	})

	server := &http.Server{
		Addr:         cfg.HTTPAddr,
		Handler:      router,
		ReadTimeout:  cfg.HTTPReadTimeout,
		WriteTimeout: cfg.HTTPWriteTimeout,
		IdleTimeout:  cfg.HTTPIdleTimeout,
	}

	log.Printf("api listening on %s", cfg.HTTPAddr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
}

func handleNotify(cfg config.Config, requestStore requestStore, queue streamQueue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var payload notifyRequest
		decoder := json.NewDecoder(r.Body)
		if err := decoder.Decode(&payload); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid_request", Message: "invalid json body"})
			return
		}

		if strings.TrimSpace(payload.TargetURL) == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid_request", Message: "target_url is required"})
			return
		}
		if err := validateURL(payload.TargetURL); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid_request", Message: "target_url is invalid"})
			return
		}

		method := strings.ToUpper(strings.TrimSpace(payload.Method))
		if method == "" {
			method = http.MethodPost
		}
		if !isAllowedMethod(method) {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid_request", Message: "method is not allowed"})
			return
		}

		timeoutMS := payload.TimeoutMS
		if timeoutMS <= 0 {
			timeoutMS = int(cfg.RequestTimeoutDefault.Milliseconds())
		}

		maxRetries := payload.MaxRetries
		if maxRetries <= 0 {
			maxRetries = cfg.MaxRetriesDefault
		}

		ctx := r.Context()
		if payload.IdempotencyKey != "" {
			existing, err := requestStore.GetByIdempotency(ctx, payload.IdempotencyKey)
			if err == nil {
				writeJSON(w, http.StatusOK, notifyResponse{RequestID: existing.ID.String(), Status: existing.Status})
				return
			}
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "server_error", Message: "database error"})
				return
			}
		}

		backpressured, info, err := queue.IsBackpressured(ctx)
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "queue_error", Message: "queue unavailable"})
			return
		}
		if backpressured {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusTooManyRequests, backpressureResponse{
				Error:      "queue_backpressure",
				Message:    "queue backlog exceeds limit",
				Backlog:    info.Total,
				MaxBacklog: cfg.QueueMaxBacklog,
			})
			return
		}

		req, created, err := requestStore.CreateRequest(ctx, store.CreateRequestParams{
			TargetURL:      payload.TargetURL,
			Method:         method,
			Headers:        payload.Headers,
			Body:           payload.Body,
			TimeoutMS:      timeoutMS,
			MaxRetries:     maxRetries,
			IdempotencyKey: payload.IdempotencyKey,
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "server_error", Message: "database error"})
			return
		}

		if created {
			if err := queue.Enqueue(ctx, req.ID.String()); err != nil {
				writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "queue_error", Message: "failed to enqueue"})
				return
			}
			_ = requestStore.UpdateQueuedAt(ctx, req.ID, time.Now().UTC())
		}

		writeJSON(w, http.StatusAccepted, notifyResponse{RequestID: req.ID.String(), Status: req.Status})
	}
}

func handleStatus(requestStore requestStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		idParam := chi.URLParam(r, "id")
		id, err := uuid.Parse(idParam)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid_request", Message: "invalid request id"})
			return
		}

		req, err := requestStore.GetRequest(r.Context(), id)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				writeJSON(w, http.StatusNotFound, errorResponse{Error: "not_found", Message: "request not found"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "server_error", Message: "database error"})
			return
		}

		writeJSON(w, http.StatusOK, statusResponse{
			RequestID:   req.ID.String(),
			Status:      req.Status,
			Attempts:    req.Attempts,
			MaxRetries:  req.MaxRetries,
			LastError:   req.LastError,
			NextRetryAt: req.NextRetryAt,
			CreatedAt:   req.CreatedAt,
			UpdatedAt:   req.UpdatedAt,
		})
	}
}

func writeJSON(w http.ResponseWriter, status int, payload interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("write response error: %v", err)
	}
}

func validateURL(raw string) error {
	parsed, err := url.ParseRequestURI(raw)
	if err != nil {
		return err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("invalid scheme")
	}
	return nil
}

func isAllowedMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead, http.MethodOptions:
		return true
	default:
		return false
	}
}
