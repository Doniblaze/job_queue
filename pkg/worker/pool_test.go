package worker

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/doniblaze/distributed-job-queue/pkg/broker"
	"github.com/doniblaze/distributed-job-queue/pkg/job"
)

// mockBroker is an in-memory broker for unit testing the worker pool
// without requiring Redis.
type mockBroker struct {
	mu        sync.Mutex
	pending   []*job.Job
	active    map[string]*job.Job
	dead      []*broker.DeadLetterEntry
	ackCount  int64
	nackCount int64
}

func newMockBroker() *mockBroker {
	return &mockBroker{
		active: make(map[string]*job.Job),
	}
}

func (m *mockBroker) Enqueue(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j.State = job.StatePending
	m.pending = append(m.pending, j)
	return nil
}

func (m *mockBroker) Dequeue(_ context.Context, queue string) (*job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for i, j := range m.pending {
		if j.Queue == queue {
			m.pending = append(m.pending[:i], m.pending[i+1:]...)
			j.State = job.StateActive
			j.Attempt++
			m.active[j.ID] = j
			return j, nil
		}
	}
	return nil, nil
}

func (m *mockBroker) Schedule(_ context.Context, j *job.Job) error {
	return m.Enqueue(context.Background(), j)
}

func (m *mockBroker) PromoteScheduled(_ context.Context, _ string) (int64, error) {
	return 0, nil
}

func (m *mockBroker) Ack(_ context.Context, j *job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.active, j.ID)
	atomic.AddInt64(&m.ackCount, 1)
	return nil
}

func (m *mockBroker) Nack(_ context.Context, j *job.Job, err error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.active, j.ID)
	atomic.AddInt64(&m.nackCount, 1)

	if j.ShouldRetry() {
		j.State = job.StateRetrying
		m.pending = append(m.pending, j)
	} else {
		j.State = job.StateDead
		m.dead = append(m.dead, &broker.DeadLetterEntry{
			Job:       j,
			DiedAt:    time.Now(),
			LastError: err.Error(),
		})
	}
	return nil
}

func (m *mockBroker) Kill(_ context.Context, j *job.Job, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.active, j.ID)
	j.State = job.StateDead
	m.dead = append(m.dead, &broker.DeadLetterEntry{
		Job:       j,
		DiedAt:    time.Now(),
		LastError: reason,
	})
	return nil
}

func (m *mockBroker) DeadLetterJobs(_ context.Context, _ string, limit, offset int64) ([]*broker.DeadLetterEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	start := int(offset)
	if start >= len(m.dead) {
		return nil, nil
	}
	end := start + int(limit)
	if end > len(m.dead) {
		end = len(m.dead)
	}
	return m.dead[start:end], nil
}

func (m *mockBroker) RetryDeadJob(_ context.Context, _ string, jobID string) error    { return nil }
func (m *mockBroker) PurgeDeadLetterQueue(_ context.Context, _ string) (int64, error) { return 0, nil }
func (m *mockBroker) GetJob(_ context.Context, _ string) (*job.Job, error)            { return nil, nil }
func (m *mockBroker) Stats(_ context.Context, _ string) (*broker.QueueStats, error) {
	return &broker.QueueStats{}, nil
}
func (m *mockBroker) Heartbeat(_ context.Context, _ string, _ time.Duration) error { return nil }
func (m *mockBroker) Ping(_ context.Context) error                                 { return nil }
func (m *mockBroker) Close() error                                                 { return nil }

// --- Tests ---

func TestPoolProcessesJobs(t *testing.T) {
	brk := newMockBroker()
	var processed int64

	cfg := DefaultPoolConfig()
	cfg.Concurrency = 2
	cfg.Queues = []string{"default"}
	cfg.PollInterval = 10 * time.Millisecond

	pool := NewPool(brk, cfg)
	pool.Handle("test.job", func(ctx context.Context, j *job.Job) error {
		atomic.AddInt64(&processed, 1)
		return nil
	})

	// Enqueue 5 jobs
	for i := 0; i < 5; i++ {
		j, _ := job.New("test.job", map[string]int{"i": i})
		brk.Enqueue(context.Background(), j)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go pool.Start(ctx)
	time.Sleep(500 * time.Millisecond)
	cancel()
	time.Sleep(100 * time.Millisecond)

	count := atomic.LoadInt64(&processed)
	if count != 5 {
		t.Errorf("expected 5 jobs processed, got %d", count)
	}
}

func TestPoolRetryOnFailure(t *testing.T) {
	brk := newMockBroker()
	var attempts int64

	cfg := DefaultPoolConfig()
	cfg.Concurrency = 1
	cfg.Queues = []string{"default"}
	cfg.PollInterval = 10 * time.Millisecond

	pool := NewPool(brk, cfg)
	pool.Handle("failing.job", func(ctx context.Context, j *job.Job) error {
		atomic.AddInt64(&attempts, 1)
		return fmt.Errorf("simulated error")
	})

	// Create a job with 2 max retries
	j, _ := job.NewWithOptions("failing.job", nil, job.WithMaxRetries(2))
	brk.Enqueue(context.Background(), j)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go pool.Start(ctx)
	time.Sleep(500 * time.Millisecond)
	cancel()
	time.Sleep(100 * time.Millisecond)

	count := atomic.LoadInt64(&attempts)
	if count < 2 {
		t.Errorf("expected at least 2 attempts, got %d", count)
	}
}

func TestPoolDeadLetterQueue(t *testing.T) {
	brk := newMockBroker()

	cfg := DefaultPoolConfig()
	cfg.Concurrency = 1
	cfg.Queues = []string{"default"}
	cfg.PollInterval = 10 * time.Millisecond

	pool := NewPool(brk, cfg)
	pool.Handle("always.fails", func(ctx context.Context, j *job.Job) error {
		return fmt.Errorf("permanent failure")
	})

	// Job with 0 max retries → should go straight to DLQ
	j, _ := job.NewWithOptions("always.fails", nil, job.WithMaxRetries(0))
	brk.Enqueue(context.Background(), j)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go pool.Start(ctx)
	time.Sleep(500 * time.Millisecond)
	cancel()
	time.Sleep(100 * time.Millisecond)

	brk.mu.Lock()
	deadCount := len(brk.dead)
	brk.mu.Unlock()

	if deadCount != 1 {
		t.Errorf("expected 1 dead job, got %d", deadCount)
	}
}

func TestPoolUnregisteredHandler(t *testing.T) {
	brk := newMockBroker()

	cfg := DefaultPoolConfig()
	cfg.Concurrency = 1
	cfg.Queues = []string{"default"}
	cfg.PollInterval = 10 * time.Millisecond

	pool := NewPool(brk, cfg)
	// No handlers registered

	j, _ := job.New("unknown.type", nil)
	brk.Enqueue(context.Background(), j)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	go pool.Start(ctx)
	time.Sleep(300 * time.Millisecond)
	cancel()
	time.Sleep(100 * time.Millisecond)

	brk.mu.Lock()
	deadCount := len(brk.dead)
	brk.mu.Unlock()

	if deadCount != 1 {
		t.Errorf("expected 1 dead job for unregistered handler, got %d", deadCount)
	}
}

func TestPoolGracefulShutdown(t *testing.T) {
	brk := newMockBroker()
	var started, finished int64

	cfg := DefaultPoolConfig()
	cfg.Concurrency = 1
	cfg.Queues = []string{"default"}
	cfg.PollInterval = 10 * time.Millisecond
	cfg.ShutdownTimeout = 5 * time.Second

	pool := NewPool(brk, cfg)
	pool.Handle("slow.job", func(ctx context.Context, j *job.Job) error {
		atomic.AddInt64(&started, 1)
		time.Sleep(200 * time.Millisecond) // simulate slow work
		atomic.AddInt64(&finished, 1)
		return nil
	})

	j, _ := job.New("slow.job", nil)
	brk.Enqueue(context.Background(), j)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		pool.Start(ctx)
		close(done)
	}()

	// Wait for the job to start
	time.Sleep(100 * time.Millisecond)
	// Trigger shutdown
	cancel()

	select {
	case <-done:
		// Pool stopped
	case <-time.After(10 * time.Second):
		t.Fatal("pool did not stop within timeout")
	}

	if atomic.LoadInt64(&finished) != 1 {
		t.Error("expected the in-flight job to complete before shutdown")
	}
}
