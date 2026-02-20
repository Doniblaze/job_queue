package broker

import (
	"context"
	"time"

	"github.com/doniblaze/distributed-job-queue/pkg/job"
)

type QueueStats struct {
	QueueName string `json:"queue_name"`
	Pending   int64  `json:"pending"`
	Active    int64  `json:"active"`
	Scheduled int64  `json:"scheduled"`
	Retrying  int64  `json:"retrying"`
	Dead      int64  `json:"dead"`
	Completed int64  `json:"completed"`
	Failed    int64  `json:"failed"`
}

type DeadLetterEntry struct {
	Job       *job.Job  `json:"job"`
	DiedAt    time.Time `json:"died_at"`
	LastError string    `json:"last_error"`
}

type Broker interface {
	Enqueue(ctx context.Context, j *job.Job) error
	Dequeue(ctx context.Context, queue string) (*job.Job, error)
	Schedule(ctx context.Context, j *job.Job) error
	PromoteScheduled(ctx context.Context, queue string) (int64, error)
	Ack(ctx context.Context, j *job.Job) error
	Nack(ctx context.Context, j *job.Job, processingErr error) error
	Kill(ctx context.Context, j *job.Job, reason string) error
	DeadLetterJobs(ctx context.Context, queue string, limit, offset int64) ([]*DeadLetterEntry, error)
	RetryDeadJob(ctx context.Context, queue string, jobID string) error
	PurgeDeadLetterQueue(ctx context.Context, queue string) (int64, error)
	GetJob(ctx context.Context, jobID string) (*job.Job, error)
	Stats(ctx context.Context, queue string) (*QueueStats, error)
	Heartbeat(ctx context.Context, workerID string, ttl time.Duration) error
	Ping(ctx context.Context) error
	Close() error
}
