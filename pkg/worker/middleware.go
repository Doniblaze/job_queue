package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/doniblaze/distributed-job-queue/pkg/job"
)

func LoggingMiddleware(logger *slog.Logger) Middleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, j *job.Job) error {
			logger.Info("processing job",
				slog.String("job_id", j.ID),
				slog.String("type", j.Type),
				slog.String("queue", j.Queue),
				slog.Int("attempt", j.Attempt),
			)

			start := time.Now()
			err := next(ctx, j)
			elapsed := time.Since(start)

			if err != nil {
				logger.Error("job processing failed",
					slog.String("job_id", j.ID),
					slog.Duration("elapsed", elapsed),
					slog.String("error", err.Error()),
				)
			} else {
				logger.Info("job processing succeeded",
					slog.String("job_id", j.ID),
					slog.Duration("elapsed", elapsed),
				)
			}
			return err
		}
	}
}

func RecoveryMiddleware(logger *slog.Logger) Middleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, j *job.Job) (err error) {
			defer func() {
				if r := recover(); r != nil {
					logger.Error("recovered from panic in handler",
						slog.String("job_id", j.ID),
						slog.Any("panic", r),
					)
					err = context.Canceled
				}
			}()
			return next(ctx, j)
		}
	}
}

func TimeoutMiddleware(timeout time.Duration) Middleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, j *job.Job) error {
			tCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			return next(tCtx, j)
		}
	}
}
