package job

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type Priority int

const (
	PriorityLow      Priority = 1
	PriorityDefault  Priority = 5
	PriorityHigh     Priority = 10
	PriorityCritical Priority = 20
)

func (p Priority) String() string {
	switch {
	case p >= PriorityCritical:
		return "CRITICAL"
	case p >= PriorityHigh:
		return "HIGH"
	case p >= PriorityDefault:
		return "DEFAULT"
	default:
		return "LOW"
	}
}

type State string

const (
	StatePending   State = "pending"
	StateScheduled State = "scheduled"
	StateActive    State = "active"
	StateRetrying  State = "retrying"
	StateCompleted State = "completed"
	StateFailed    State = "failed"
	StateDead      State = "dead"
)

type RetryPolicy struct {
	MaxRetries     int           `json:"max_retries"`
	InitialBackoff time.Duration `json:"initial_backoff"`
	MaxBackoff     time.Duration `json:"max_backoff"`
	BackoffFactor  float64       `json:"backoff_factor"`
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxRetries:     5,
		InitialBackoff: 1 * time.Second,
		MaxBackoff:     5 * time.Minute,
		BackoffFactor:  2.0,
	}
}

// NextBackoff computes exponential backoff capped at MaxBackoff.
func (rp RetryPolicy) NextBackoff(attempt int) time.Duration {
	if attempt <= 0 {
		return rp.InitialBackoff
	}
	backoff := rp.InitialBackoff
	for i := 0; i < attempt; i++ {
		backoff = time.Duration(float64(backoff) * rp.BackoffFactor)
		if backoff > rp.MaxBackoff {
			return rp.MaxBackoff
		}
	}
	return backoff
}

type Job struct {
	ID          string          `json:"id"`
	Queue       string          `json:"queue"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Priority    Priority        `json:"priority"`
	State       State           `json:"state"`
	RetryPolicy RetryPolicy     `json:"retry_policy"`
	Attempt     int             `json:"attempt"`
	MaxAttempts int             `json:"max_attempts"`
	LastError   string          `json:"last_error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	ScheduledAt time.Time       `json:"scheduled_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
	FailedAt    *time.Time      `json:"failed_at,omitempty"`
	Deadline    *time.Time      `json:"deadline,omitempty"`
}

func New(jobType string, payload interface{}) (*Job, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal job payload: %w", err)
	}

	now := time.Now().UTC()
	return &Job{
		ID:          uuid.New().String(),
		Queue:       "default",
		Type:        jobType,
		Payload:     data,
		Priority:    PriorityDefault,
		State:       StatePending,
		RetryPolicy: DefaultRetryPolicy(),
		Attempt:     0,
		MaxAttempts: 5,
		CreatedAt:   now,
		UpdatedAt:   now,
		ScheduledAt: now,
	}, nil
}

type Option func(*Job)

func WithQueue(queue string) Option {
	return func(j *Job) { j.Queue = queue }
}

func WithPriority(p Priority) Option {
	return func(j *Job) { j.Priority = p }
}

func WithMaxRetries(n int) Option {
	return func(j *Job) {
		j.MaxAttempts = n
		j.RetryPolicy.MaxRetries = n
	}
}

func WithDelay(d time.Duration) Option {
	return func(j *Job) {
		j.ScheduledAt = time.Now().UTC().Add(d)
		j.State = StateScheduled
	}
}

func WithDeadline(t time.Time) Option {
	return func(j *Job) { j.Deadline = &t }
}

func WithRetryPolicy(rp RetryPolicy) Option {
	return func(j *Job) {
		j.RetryPolicy = rp
		j.MaxAttempts = rp.MaxRetries
	}
}

func NewWithOptions(jobType string, payload interface{}, opts ...Option) (*Job, error) {
	j, err := New(jobType, payload)
	if err != nil {
		return nil, err
	}
	for _, opt := range opts {
		opt(j)
	}
	return j, nil
}

func (j *Job) Marshal() ([]byte, error) {
	return json.Marshal(j)
}

func Unmarshal(data []byte) (*Job, error) {
	var j Job
	if err := json.Unmarshal(data, &j); err != nil {
		return nil, fmt.Errorf("failed to unmarshal job: %w", err)
	}
	return &j, nil
}

func (j *Job) ShouldRetry() bool {
	return j.Attempt < j.MaxAttempts
}

func (j *Job) IsExpired() bool {
	if j.Deadline == nil {
		return false
	}
	return time.Now().UTC().After(*j.Deadline)
}
