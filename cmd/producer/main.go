package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"time"

	redisbroker "github.com/doniblaze/distributed-job-queue/pkg/broker/redis"
	"github.com/doniblaze/distributed-job-queue/pkg/job"
	"github.com/doniblaze/distributed-job-queue/pkg/producer"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	brk, err := redisbroker.New(redisbroker.DefaultConfig())
	if err != nil {
		logger.Error("failed to connect to Redis", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer brk.Close()

	client := producer.NewClient(brk, logger)
	ctx := context.Background()

	fmt.Println("=== Distributed Job Queue — Producer Demo ===")
	fmt.Println()

	fmt.Println("1. Enqueuing email.send job (default priority)...")
	j, err := client.Enqueue(ctx, "email.send", map[string]string{
		"to":      "user@example.com",
		"subject": "Welcome!",
		"body":    "Hello and welcome to our platform.",
	})
	if err != nil {
		logger.Error("enqueue failed", slog.String("error", err.Error()))
	} else {
		fmt.Printf("   → Job ID: %s | Queue: %s | Priority: %s\n\n", j.ID, j.Queue, j.Priority)
	}

	fmt.Println("2. Enqueuing image.resize job (HIGH priority, critical queue)...")
	j, err = client.Enqueue(ctx, "image.resize",
		map[string]string{
			"image_url": "https://example.com/photo.jpg",
			"width":     "800",
			"height":    "600",
		},
		job.WithPriority(job.PriorityHigh),
		job.WithQueue("critical"),
	)
	if err != nil {
		logger.Error("enqueue failed", slog.String("error", err.Error()))
	} else {
		fmt.Printf("   → Job ID: %s | Queue: %s | Priority: %s\n\n", j.ID, j.Queue, j.Priority)
	}

	fmt.Println("3. Enqueuing webhook.deliver job (CRITICAL priority, 30s deadline)...")
	j, err = client.Enqueue(ctx, "webhook.deliver",
		map[string]string{
			"url":     "https://api.partner.com/hook",
			"event":   "order.completed",
			"payload": `{"order_id": "ORD-12345"}`,
		},
		job.WithPriority(job.PriorityCritical),
		job.WithQueue("critical"),
		job.WithDeadline(time.Now().Add(30*time.Second)),
		job.WithMaxRetries(3),
	)
	if err != nil {
		logger.Error("enqueue failed", slog.String("error", err.Error()))
	} else {
		fmt.Printf("   → Job ID: %s | Queue: %s | Priority: %s\n\n", j.ID, j.Queue, j.Priority)
	}

	fmt.Println("4. Enqueuing report.generate job (delayed by 10s)...")
	j, err = client.EnqueueScheduled(ctx, "report.generate",
		map[string]string{
			"report_type": "monthly_sales",
			"format":      "pdf",
		},
		job.WithDelay(10*time.Second),
		job.WithQueue("low"),
		job.WithPriority(job.PriorityLow),
	)
	if err != nil {
		logger.Error("schedule failed", slog.String("error", err.Error()))
	} else {
		fmt.Printf("   → Job ID: %s | Queue: %s | Scheduled: %s\n\n", j.ID, j.Queue, j.ScheduledAt.Format(time.RFC3339))
	}

	fmt.Println("5. Enqueuing flaky.task job (demonstrates retry logic)...")
	j, err = client.Enqueue(ctx, "flaky.task",
		map[string]string{"action": "unstable_operation"},
		job.WithMaxRetries(3),
		job.WithRetryPolicy(job.RetryPolicy{
			MaxRetries:     3,
			InitialBackoff: 2 * time.Second,
			MaxBackoff:     30 * time.Second,
			BackoffFactor:  2.0,
		}),
	)
	if err != nil {
		logger.Error("enqueue failed", slog.String("error", err.Error()))
	} else {
		fmt.Printf("   → Job ID: %s | MaxRetries: %d\n\n", j.ID, j.MaxAttempts)
	}

	fmt.Println("6. Batch enqueuing 20 email.send jobs...")
	for i := 0; i < 20; i++ {
		_, err := client.Enqueue(ctx, "email.send",
			map[string]string{
				"to":      fmt.Sprintf("user%d@example.com", i),
				"subject": fmt.Sprintf("Notification #%d", i),
			},
			job.WithQueue("default"),
		)
		if err != nil {
			logger.Error("batch enqueue failed",
				slog.Int("index", i),
				slog.String("error", err.Error()),
			)
		}
	}
	fmt.Println("   → 20 jobs enqueued to default queue")
	fmt.Println()

	fmt.Println("7. Queue statistics:")
	for _, queue := range []string{"critical", "default", "low"} {
		stats, err := client.Stats(ctx, queue)
		if err != nil {
			logger.Error("stats failed", slog.String("queue", queue), slog.String("error", err.Error()))
			continue
		}
		data, _ := json.MarshalIndent(stats, "   ", "  ")
		fmt.Printf("   %s:\n   %s\n\n", queue, string(data))
	}

	fmt.Println("=== Producer demo complete ===")
}
