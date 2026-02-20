package producer

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/doniblaze/distributed-job-queue/pkg/broker"
	"github.com/doniblaze/distributed-job-queue/pkg/job"
)

type Client struct {
	broker broker.Broker
	logger *slog.Logger
}

func NewClient(b broker.Broker, logger *slog.Logger) *Client {
	if logger == nil {
		logger = slog.Default()
	}
	return &Client{broker: b, logger: logger}
}

func (c *Client) Enqueue(ctx context.Context, jobType string, payload interface{}, opts ...job.Option) (*job.Job, error) {
	j, err := job.NewWithOptions(jobType, payload, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create job: %w", err)
	}

	if err := c.broker.Enqueue(ctx, j); err != nil {
		return nil, fmt.Errorf("failed to enqueue job: %w", err)
	}

	c.logger.Info("job enqueued",
		slog.String("job_id", j.ID),
		slog.String("type", j.Type),
		slog.String("queue", j.Queue),
		slog.String("priority", j.Priority.String()),
	)

	return j, nil
}

func (c *Client) EnqueueScheduled(ctx context.Context, jobType string, payload interface{}, opts ...job.Option) (*job.Job, error) {
	j, err := job.NewWithOptions(jobType, payload, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create job: %w", err)
	}

	if err := c.broker.Schedule(ctx, j); err != nil {
		return nil, fmt.Errorf("failed to schedule job: %w", err)
	}

	c.logger.Info("job scheduled",
		slog.String("job_id", j.ID),
		slog.String("type", j.Type),
		slog.String("queue", j.Queue),
		slog.String("scheduled_at", j.ScheduledAt.String()),
	)

	return j, nil
}

func (c *Client) GetJob(ctx context.Context, jobID string) (*job.Job, error) {
	return c.broker.GetJob(ctx, jobID)
}

func (c *Client) Stats(ctx context.Context, queue string) (*broker.QueueStats, error) {
	return c.broker.Stats(ctx, queue)
}

func (c *Client) DeadLetterJobs(ctx context.Context, queue string, limit, offset int64) ([]*broker.DeadLetterEntry, error) {
	return c.broker.DeadLetterJobs(ctx, queue, limit, offset)
}

func (c *Client) RetryDeadJob(ctx context.Context, queue, jobID string) error {
	if err := c.broker.RetryDeadJob(ctx, queue, jobID); err != nil {
		return fmt.Errorf("failed to retry dead job: %w", err)
	}
	c.logger.Info("retried dead job", slog.String("job_id", jobID), slog.String("queue", queue))
	return nil
}

func (c *Client) PurgeDeadLetterQueue(ctx context.Context, queue string) (int64, error) {
	return c.broker.PurgeDeadLetterQueue(ctx, queue)
}
