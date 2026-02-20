package job

import (
	"encoding/json"
	"testing"
	"time"
)

func TestNewJob(t *testing.T) {
	payload := map[string]string{"email": "test@example.com"}
	j, err := New("email.send", payload)

	if err != nil {
		t.Fatalf("New() returned error: %v", err)
	}

	if j.ID == "" {
		t.Error("expected non-empty ID")
	}
	if j.Type != "email.send" {
		t.Errorf("expected type 'email.send', got '%s'", j.Type)
	}
	if j.Queue != "default" {
		t.Errorf("expected queue 'default', got '%s'", j.Queue)
	}
	if j.Priority != PriorityDefault {
		t.Errorf("expected priority %d, got %d", PriorityDefault, j.Priority)
	}
	if j.State != StatePending {
		t.Errorf("expected state 'pending', got '%s'", j.State)
	}
	if j.Attempt != 0 {
		t.Errorf("expected attempt 0, got %d", j.Attempt)
	}
	if j.MaxAttempts != 5 {
		t.Errorf("expected max attempts 5, got %d", j.MaxAttempts)
	}

	// Verify payload
	var p map[string]string
	if err := json.Unmarshal(j.Payload, &p); err != nil {
		t.Fatalf("failed to unmarshal payload: %v", err)
	}
	if p["email"] != "test@example.com" {
		t.Errorf("payload mismatch, got '%s'", p["email"])
	}
}

func TestNewWithOptions(t *testing.T) {
	j, err := NewWithOptions("webhook.deliver",
		map[string]string{"url": "https://example.com"},
		WithQueue("critical"),
		WithPriority(PriorityCritical),
		WithMaxRetries(10),
	)

	if err != nil {
		t.Fatalf("NewWithOptions() returned error: %v", err)
	}

	if j.Queue != "critical" {
		t.Errorf("expected queue 'critical', got '%s'", j.Queue)
	}
	if j.Priority != PriorityCritical {
		t.Errorf("expected priority %d, got %d", PriorityCritical, j.Priority)
	}
	if j.MaxAttempts != 10 {
		t.Errorf("expected max attempts 10, got %d", j.MaxAttempts)
	}
}

func TestWithDelay(t *testing.T) {
	before := time.Now().UTC()
	j, err := NewWithOptions("test", map[string]string{}, WithDelay(5*time.Second))
	if err != nil {
		t.Fatalf("NewWithOptions() returned error: %v", err)
	}

	if j.State != StateScheduled {
		t.Errorf("expected state 'scheduled', got '%s'", j.State)
	}
	if j.ScheduledAt.Before(before.Add(4 * time.Second)) {
		t.Error("scheduled_at is too early")
	}
}

func TestWithDeadline(t *testing.T) {
	deadline := time.Now().UTC().Add(1 * time.Hour)
	j, err := NewWithOptions("test", map[string]string{}, WithDeadline(deadline))
	if err != nil {
		t.Fatalf("NewWithOptions() returned error: %v", err)
	}

	if j.Deadline == nil {
		t.Fatal("expected non-nil deadline")
	}
	if !j.Deadline.Equal(deadline) {
		t.Errorf("deadline mismatch: got %v, want %v", j.Deadline, deadline)
	}
}

func TestMarshalUnmarshal(t *testing.T) {
	original, err := NewWithOptions("test.type",
		map[string]int{"count": 42},
		WithQueue("high"),
		WithPriority(PriorityHigh),
	)
	if err != nil {
		t.Fatalf("NewWithOptions() returned error: %v", err)
	}

	data, err := original.Marshal()
	if err != nil {
		t.Fatalf("Marshal() returned error: %v", err)
	}

	restored, err := Unmarshal(data)
	if err != nil {
		t.Fatalf("Unmarshal() returned error: %v", err)
	}

	if original.ID != restored.ID {
		t.Errorf("ID mismatch: %s != %s", original.ID, restored.ID)
	}
	if original.Type != restored.Type {
		t.Errorf("Type mismatch: %s != %s", original.Type, restored.Type)
	}
	if original.Queue != restored.Queue {
		t.Errorf("Queue mismatch: %s != %s", original.Queue, restored.Queue)
	}
	if original.Priority != restored.Priority {
		t.Errorf("Priority mismatch: %d != %d", original.Priority, restored.Priority)
	}
}

func TestShouldRetry(t *testing.T) {
	j, _ := New("test", nil)
	j.MaxAttempts = 3

	j.Attempt = 0
	if !j.ShouldRetry() {
		t.Error("expected ShouldRetry() = true at attempt 0")
	}

	j.Attempt = 2
	if !j.ShouldRetry() {
		t.Error("expected ShouldRetry() = true at attempt 2")
	}

	j.Attempt = 3
	if j.ShouldRetry() {
		t.Error("expected ShouldRetry() = false at attempt 3 (max)")
	}
}

func TestIsExpired(t *testing.T) {
	j, _ := New("test", nil)

	// No deadline → not expired
	if j.IsExpired() {
		t.Error("job with no deadline should not be expired")
	}

	// Future deadline → not expired
	future := time.Now().UTC().Add(1 * time.Hour)
	j.Deadline = &future
	if j.IsExpired() {
		t.Error("job with future deadline should not be expired")
	}

	// Past deadline → expired
	past := time.Now().UTC().Add(-1 * time.Hour)
	j.Deadline = &past
	if !j.IsExpired() {
		t.Error("job with past deadline should be expired")
	}
}

func TestRetryPolicyNextBackoff(t *testing.T) {
	rp := RetryPolicy{
		MaxRetries:     5,
		InitialBackoff: 1 * time.Second,
		MaxBackoff:     30 * time.Second,
		BackoffFactor:  2.0,
	}

	tests := []struct {
		attempt  int
		expected time.Duration
	}{
		{0, 1 * time.Second},   // attempt <= 0 → InitialBackoff
		{1, 2 * time.Second},   // 1s * 2.0
		{2, 4 * time.Second},   // 1s * 2.0^2
		{3, 8 * time.Second},   // 1s * 2.0^3
		{4, 16 * time.Second},  // 1s * 2.0^4
		{10, 30 * time.Second}, // capped at MaxBackoff
	}

	for _, tc := range tests {
		got := rp.NextBackoff(tc.attempt)
		if got != tc.expected {
			t.Errorf("NextBackoff(%d) = %v, want %v", tc.attempt, got, tc.expected)
		}
	}
}

func TestPriorityString(t *testing.T) {
	tests := []struct {
		p    Priority
		want string
	}{
		{PriorityLow, "LOW"},
		{PriorityDefault, "DEFAULT"},
		{PriorityHigh, "HIGH"},
		{PriorityCritical, "CRITICAL"},
		{Priority(0), "LOW"},
		{Priority(100), "CRITICAL"},
	}
	for _, tc := range tests {
		if got := tc.p.String(); got != tc.want {
			t.Errorf("Priority(%d).String() = %q, want %q", tc.p, got, tc.want)
		}
	}
}
