package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const (
	StatusPending    = "pending"
	StatusProcessing = "processing"
	StatusSuccess    = "success"
	StatusFailed     = "failed"
)

type NotificationRequest struct {
	ID             uuid.UUID
	Status         string
	Attempts       int
	MaxRetries     int
	TargetURL      string
	Method         string
	Headers        map[string]string
	Body           json.RawMessage
	TimeoutMS      int
	IdempotencyKey *string
	LastError      *string
	NextRetryAt    *time.Time
	QueuedAt       *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}
