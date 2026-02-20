package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/doniblaze/distributed-job-queue/pkg/api"
	redisbroker "github.com/doniblaze/distributed-job-queue/pkg/broker/redis"
	"github.com/doniblaze/distributed-job-queue/pkg/job"
	"github.com/doniblaze/distributed-job-queue/pkg/producer"
	"github.com/doniblaze/distributed-job-queue/pkg/worker"
)

func main() {
	redisAddr := flag.String("redis-addr", "localhost:6379", "Redis server address")
	redisPassword := flag.String("redis-password", "", "Redis password")
	redisDB := flag.Int("redis-db", 0, "Redis database number")
	httpAddr := flag.String("http-addr", ":8080", "HTTP API listen address")
	concurrency := flag.Int("concurrency", 10, "Number of concurrent workers")
	queuesStr := flag.String("queues", "critical,default,low", "Comma-separated queue names in priority order")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
	slog.SetDefault(logger)

	redisCfg := redisbroker.Config{
		Addr:         *redisAddr,
		Password:     *redisPassword,
		DB:           *redisDB,
		PoolSize:     *concurrency + 10,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	}

	brk, err := redisbroker.New(redisCfg)
	if err != nil {
		logger.Error("failed to connect to Redis", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer brk.Close()

	logger.Info("connected to Redis", slog.String("addr", *redisAddr))

	client := producer.NewClient(brk, logger)

	queues := strings.Split(*queuesStr, ",")

	poolCfg := worker.DefaultPoolConfig()
	poolCfg.Concurrency = *concurrency
	poolCfg.Queues = queues
	poolCfg.Logger = logger

	pool := worker.NewPool(brk, poolCfg)
	registerHandlers(pool, logger)
	pool.Use(worker.LoggingMiddleware(logger))
	pool.Use(worker.TimeoutMiddleware(5 * time.Minute))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	apiServer := api.NewServer(client, logger)
	httpServer := &http.Server{
		Addr:         *httpAddr,
		Handler:      apiServer,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("starting HTTP API server", slog.String("addr", *httpAddr))
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("HTTP server error", slog.String("error", err.Error()))
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := pool.Start(ctx); err != nil {
			logger.Error("worker pool error", slog.String("error", err.Error()))
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("HTTP server shutdown error", slog.String("error", err.Error()))
	}

	wg.Wait()
	logger.Info("server stopped")
}

func registerHandlers(pool *worker.Pool, logger *slog.Logger) {
	pool.Handle("email.send", func(ctx context.Context, j *job.Job) error {
		logger.Info("sending email", slog.String("job_id", j.ID), slog.String("payload", string(j.Payload)))
		time.Sleep(500 * time.Millisecond)
		return nil
	})

	pool.Handle("image.resize", func(ctx context.Context, j *job.Job) error {
		logger.Info("resizing image", slog.String("job_id", j.ID))
		time.Sleep(2 * time.Second)
		return nil
	})

	pool.Handle("webhook.deliver", func(ctx context.Context, j *job.Job) error {
		logger.Info("delivering webhook", slog.String("job_id", j.ID))
		time.Sleep(300 * time.Millisecond)
		return nil
	})

	pool.Handle("report.generate", func(ctx context.Context, j *job.Job) error {
		logger.Info("generating report", slog.String("job_id", j.ID))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return nil
		}
	})

	var attempt int
	pool.Handle("flaky.task", func(ctx context.Context, j *job.Job) error {
		attempt++
		if attempt%2 == 1 {
			return fmt.Errorf("random failure on attempt %d", attempt)
		}
		logger.Info("flaky task succeeded", slog.String("job_id", j.ID))
		return nil
	})
}
