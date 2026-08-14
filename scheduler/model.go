package scheduler

import "time"

type Queue struct {
	Name          string        `json:"name"`
	LeaseDuration time.Duration `json:"lease_duration"`
	MaxAttempts   int           `json:"max_attempts"`
}

type Job struct {
	ID             string    `json:"id"`
	Queue          string    `json:"queue"`
	IdempotencyKey string    `json:"idempotency_key"`
	Payload        []byte    `json:"payload"`
	Priority       int       `json:"priority"`
	State          string    `json:"state"`
	Attempts       int       `json:"attempts"`
	ScheduledAt    time.Time `json:"scheduled_at"`
	AvailableAt    time.Time `json:"available_at"`
	LeaseOwner     string    `json:"lease_owner,omitempty"`
	LeaseToken     string    `json:"lease_token,omitempty"`
	LeaseExpiresAt time.Time `json:"lease_expires_at,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

type SubmitRequest struct {
	Queue          string
	IdempotencyKey string
	Payload        []byte
	Priority       int
	ScheduledAt    time.Time
}

type AuditEntry struct {
	Sequence int64     `json:"sequence"`
	Queue    string    `json:"queue"`
	JobID    string    `json:"job_id"`
	Action   string    `json:"action"`
	At       time.Time `json:"at"`
}
