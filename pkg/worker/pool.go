package worker

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/doniblaze/distributed-job-queue/pkg/broker"
	"github.com/doniblaze/distributed-job-queue/pkg/job"
)

type HandlerFunc func(ctx context.Context, j *job.Job) error

type Middleware func(HandlerFunc) HandlerFunc

type PoolConfig struct {
	Concurrency       int
	Queues            []string
	PollInterval      time.Duration
	SchedulerInterval time.Duration
	HeartbeatInterval time.Duration
	ShutdownTimeout   time.Duration
	Logger            *slog.Logger
}

func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		Concurrency:       10,
		Queues:            []string{"critical", "default", "low"},
		PollInterval:      100 * time.Millisecond,
		SchedulerInterval: 500 * time.Millisecond,
		HeartbeatInterval: 15 * time.Second,
		ShutdownTimeout:   30 * time.Second,
		Logger:            slog.Default(),
	}
}

type Pool struct {
	id         string
	config     PoolConfig
	broker     broker.Broker
	handlers   map[string]HandlerFunc
	middleware []Middleware
	wg         sync.WaitGroup
	cancel     context.CancelFunc
	mu         sync.RWMutex
	running    bool
}

func NewPool(b broker.Broker, config PoolConfig) *Pool {
	return &Pool{
		id:       fmt.Sprintf("worker-%s", uuid.New().String()[:8]),
		config:   config,
		broker:   b,
		handlers: make(map[string]HandlerFunc),
	}
}

func (p *Pool) Handle(jobType string, handler HandlerFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.handlers[jobType] = handler
}

func (p *Pool) Use(mw ...Middleware) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.middleware = append(p.middleware, mw...)
}

func (p *Pool) Start(ctx context.Context) error {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return fmt.Errorf("pool %s is already running", p.id)
	}
	p.running = true
	p.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	p.cancel = cancel

	p.config.Logger.Info("starting worker pool",
		slog.String("pool_id", p.id),
		slog.Int("concurrency", p.config.Concurrency),
		slog.Any("queues", p.config.Queues),
		slog.Int("handlers_registered", len(p.handlers)),
	)

	for i := 0; i < p.config.Concurrency; i++ {
		p.wg.Add(1)
		go p.worker(ctx, i)
	}

	p.wg.Add(1)
	go p.scheduler(ctx)

	p.wg.Add(1)
	go p.heartbeat(ctx)

	<-ctx.Done()

	p.config.Logger.Info("shutting down worker pool", slog.String("pool_id", p.id))

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.config.Logger.Info("all workers stopped gracefully", slog.String("pool_id", p.id))
	case <-time.After(p.config.ShutdownTimeout):
		p.config.Logger.Warn("shutdown timeout exceeded, some jobs may be orphaned",
			slog.String("pool_id", p.id),
			slog.Duration("timeout", p.config.ShutdownTimeout),
		)
	}

	p.mu.Lock()
	p.running = false
	p.mu.Unlock()

	return nil
}

func (p *Pool) Stop() {
	if p.cancel != nil {
		p.cancel()
	}
}

func (p *Pool) worker(ctx context.Context, id int) {
	defer p.wg.Done()

	logger := p.config.Logger.With(slog.Int("worker_id", id), slog.String("pool_id", p.id))
	logger.Info("worker started")

	for {
		select {
		case <-ctx.Done():
			logger.Info("worker stopping")
			return
		default:
		}

		// Poll queues in priority order — critical first, low last
		var j *job.Job
		var err error
		for _, queue := range p.config.Queues {
			j, err = p.broker.Dequeue(ctx, queue)
			if err != nil {
				logger.Error("dequeue error",
					slog.String("queue", queue),
					slog.String("error", err.Error()),
				)
				continue
			}
			if j != nil {
				break
			}
		}

		if j == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(p.config.PollInterval):
				continue
			}
		}

		p.processJob(ctx, logger, j)
	}
}

func (p *Pool) processJob(ctx context.Context, logger *slog.Logger, j *job.Job) {
	logger = logger.With(
		slog.String("job_id", j.ID),
		slog.String("job_type", j.Type),
		slog.String("queue", j.Queue),
		slog.Int("attempt", j.Attempt),
		slog.String("priority", j.Priority.String()),
	)

	if j.IsExpired() {
		logger.Warn("job expired, sending to dead letter queue")
		if err := p.broker.Kill(ctx, j, "job deadline exceeded"); err != nil {
			logger.Error("failed to kill expired job", slog.String("error", err.Error()))
		}
		return
	}

	p.mu.RLock()
	handler, ok := p.handlers[j.Type]
	p.mu.RUnlock()

	if !ok {
		logger.Error("no handler registered for job type")
		if err := p.broker.Kill(ctx, j, fmt.Sprintf("no handler for type %q", j.Type)); err != nil {
			logger.Error("failed to kill unhandled job", slog.String("error", err.Error()))
		}
		return
	}

	// Apply middleware in reverse so the first registered wraps outermost
	p.mu.RLock()
	for i := len(p.middleware) - 1; i >= 0; i-- {
		handler = p.middleware[i](handler)
	}
	p.mu.RUnlock()

	jobCtx := ctx
	var jobCancel context.CancelFunc
	if j.Deadline != nil {
		jobCtx, jobCancel = context.WithDeadline(ctx, *j.Deadline)
	} else {
		jobCtx, jobCancel = context.WithCancel(ctx)
	}
	defer jobCancel()

	start := time.Now()

	var processingErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				stack := string(debug.Stack())
				processingErr = fmt.Errorf("panic: %v\n%s", r, stack)
				logger.Error("job panicked",
					slog.Any("panic", r),
					slog.String("stack", stack),
				)
			}
		}()
		processingErr = handler(jobCtx, j)
	}()

	elapsed := time.Since(start)

	if processingErr != nil {
		logger.Warn("job failed",
			slog.String("error", processingErr.Error()),
			slog.Duration("elapsed", elapsed),
			slog.Bool("will_retry", j.ShouldRetry()),
		)
		if err := p.broker.Nack(ctx, j, processingErr); err != nil {
			logger.Error("failed to nack job", slog.String("error", err.Error()))
		}
		return
	}

	logger.Info("job completed successfully", slog.Duration("elapsed", elapsed))
	if err := p.broker.Ack(ctx, j); err != nil {
		logger.Error("failed to ack job", slog.String("error", err.Error()))
	}
}

// scheduler promotes delayed and retried jobs when their scheduled time arrives.
func (p *Pool) scheduler(ctx context.Context) {
	defer p.wg.Done()

	ticker := time.NewTicker(p.config.SchedulerInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, queue := range p.config.Queues {
				promoted, err := p.broker.PromoteScheduled(ctx, queue)
				if err != nil {
					p.config.Logger.Error("scheduler promote error",
						slog.String("queue", queue),
						slog.String("error", err.Error()),
					)
					continue
				}
				if promoted > 0 {
					p.config.Logger.Debug("promoted scheduled jobs",
						slog.String("queue", queue),
						slog.Int64("count", promoted),
					)
				}
			}
		}
	}
}

func (p *Pool) heartbeat(ctx context.Context) {
	defer p.wg.Done()

	ticker := time.NewTicker(p.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.broker.Heartbeat(ctx, p.id, p.config.HeartbeatInterval*3); err != nil {
				p.config.Logger.Error("heartbeat failed",
					slog.String("pool_id", p.id),
					slog.String("error", err.Error()),
				)
			}
		}
	}
}
