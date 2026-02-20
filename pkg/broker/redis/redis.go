package redisbroker

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/doniblaze/distributed-job-queue/pkg/broker"
	"github.com/doniblaze/distributed-job-queue/pkg/job"
	"github.com/redis/go-redis/v9"
)

type Config struct {
	Addr         string
	Password     string
	DB           int
	PoolSize     int
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

func DefaultConfig() Config {
	return Config{
		Addr:         "localhost:6379",
		Password:     "",
		DB:           0,
		PoolSize:     20,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	}
}

type RedisBroker struct {
	client *redis.Client
}

func New(cfg Config) (*RedisBroker, error) {
	client := redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis ping failed: %w", err)
	}

	return &RedisBroker{client: client}, nil
}

func pendingKey(queue string) string   { return fmt.Sprintf("queue:%s:pending", queue) }
func activeKey(queue string) string    { return fmt.Sprintf("queue:%s:active", queue) }
func scheduledKey(queue string) string { return fmt.Sprintf("queue:%s:scheduled", queue) }
func deadKey(queue string) string      { return fmt.Sprintf("queue:%s:dead", queue) }
func completedKey(queue string) string { return fmt.Sprintf("queue:%s:completed", queue) }
func failedKey(queue string) string    { return fmt.Sprintf("queue:%s:failed", queue) }
func jobKey(id string) string          { return fmt.Sprintf("job:%s", id) }

// priorityScore: higher priority + earlier creation → lower score → dequeued first.
// score = -(priority * 1e12) + timestamp_ms
func priorityScore(priority job.Priority, createdAt time.Time) float64 {
	return -float64(priority)*1e12 + float64(createdAt.UnixMilli())
}

func (b *RedisBroker) Enqueue(ctx context.Context, j *job.Job) error {
	j.State = job.StatePending
	j.UpdatedAt = time.Now().UTC()

	data, err := j.Marshal()
	if err != nil {
		return fmt.Errorf("failed to marshal job: %w", err)
	}

	pipe := b.client.TxPipeline()
	pipe.Set(ctx, jobKey(j.ID), data, 0)
	score := priorityScore(j.Priority, j.CreatedAt)
	pipe.ZAdd(ctx, pendingKey(j.Queue), redis.Z{Score: score, Member: j.ID})

	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("failed to enqueue job %s: %w", j.ID, err)
	}
	return nil
}

// Lua script for atomic dequeue — prevents two workers from grabbing the same job.
var dequeueScript = redis.NewScript(`
	local members = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '+inf', 'LIMIT', 0, 1)
	if #members == 0 then
		return nil
	end
	local jobID = members[1]
	redis.call('ZREM', KEYS[1], jobID)
	local jobData = redis.call('GET', 'job:' .. jobID)
	if jobData then
		redis.call('HSET', KEYS[2], jobID, jobData)
	end
	return jobData
`)

func (b *RedisBroker) Dequeue(ctx context.Context, queue string) (*job.Job, error) {
	result, err := dequeueScript.Run(ctx, b.client, []string{
		pendingKey(queue),
		activeKey(queue),
	}).Result()

	if err == redis.Nil || result == nil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("dequeue script failed: %w", err)
	}

	data, ok := result.(string)
	if !ok {
		return nil, fmt.Errorf("unexpected dequeue result type: %T", result)
	}

	j, err := job.Unmarshal([]byte(data))
	if err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	j.State = job.StateActive
	j.StartedAt = &now
	j.Attempt++
	j.UpdatedAt = now

	updatedData, _ := j.Marshal()
	pipe := b.client.TxPipeline()
	pipe.Set(ctx, jobKey(j.ID), updatedData, 0)
	pipe.HSet(ctx, activeKey(queue), j.ID, updatedData)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("failed to update job state: %w", err)
	}

	return j, nil
}

func (b *RedisBroker) Schedule(ctx context.Context, j *job.Job) error {
	j.State = job.StateScheduled
	j.UpdatedAt = time.Now().UTC()

	data, err := j.Marshal()
	if err != nil {
		return fmt.Errorf("failed to marshal job: %w", err)
	}

	pipe := b.client.TxPipeline()
	pipe.Set(ctx, jobKey(j.ID), data, 0)
	pipe.ZAdd(ctx, scheduledKey(j.Queue), redis.Z{
		Score:  float64(j.ScheduledAt.UnixMilli()),
		Member: j.ID,
	})

	_, err = pipe.Exec(ctx)
	return err
}

var promoteScript = redis.NewScript(`
	local now = tonumber(ARGV[1])
	local members = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now)
	local promoted = 0
	for _, jobID in ipairs(members) do
		local jobData = redis.call('GET', 'job:' .. jobID)
		if jobData then
			local job = cjson.decode(jobData)
			local score = -(job.priority * 1e12) + (now)
			redis.call('ZADD', KEYS[2], score, jobID)
			promoted = promoted + 1
		end
		redis.call('ZREM', KEYS[1], jobID)
	end
	return promoted
`)

func (b *RedisBroker) PromoteScheduled(ctx context.Context, queue string) (int64, error) {
	now := time.Now().UTC().UnixMilli()
	result, err := promoteScript.Run(ctx, b.client, []string{
		scheduledKey(queue),
		pendingKey(queue),
	}, now).Int64()

	if err != nil && err != redis.Nil {
		return 0, fmt.Errorf("promote script failed: %w", err)
	}
	return result, nil
}

func (b *RedisBroker) Ack(ctx context.Context, j *job.Job) error {
	now := time.Now().UTC()
	j.State = job.StateCompleted
	j.CompletedAt = &now
	j.UpdatedAt = now

	data, err := j.Marshal()
	if err != nil {
		return err
	}

	pipe := b.client.TxPipeline()
	pipe.HDel(ctx, activeKey(j.Queue), j.ID)
	pipe.Set(ctx, jobKey(j.ID), data, 24*time.Hour)
	pipe.Incr(ctx, completedKey(j.Queue))
	_, err = pipe.Exec(ctx)
	return err
}

// Nack handles job failure: re-schedules with backoff if retries remain,
// otherwise moves to dead letter queue.
func (b *RedisBroker) Nack(ctx context.Context, j *job.Job, processingErr error) error {
	now := time.Now().UTC()
	j.LastError = processingErr.Error()
	j.FailedAt = &now
	j.UpdatedAt = now

	b.client.HDel(ctx, activeKey(j.Queue), j.ID)

	if j.ShouldRetry() {
		backoff := j.RetryPolicy.NextBackoff(j.Attempt)
		j.State = job.StateRetrying
		j.ScheduledAt = now.Add(backoff)

		data, err := j.Marshal()
		if err != nil {
			return err
		}

		pipe := b.client.TxPipeline()
		pipe.Set(ctx, jobKey(j.ID), data, 0)
		pipe.ZAdd(ctx, scheduledKey(j.Queue), redis.Z{
			Score:  float64(j.ScheduledAt.UnixMilli()),
			Member: j.ID,
		})
		_, err = pipe.Exec(ctx)
		return err
	}

	return b.Kill(ctx, j, processingErr.Error())
}

func (b *RedisBroker) Kill(ctx context.Context, j *job.Job, reason string) error {
	now := time.Now().UTC()
	j.State = job.StateDead
	j.LastError = reason
	j.UpdatedAt = now

	data, err := j.Marshal()
	if err != nil {
		return err
	}

	entry := broker.DeadLetterEntry{
		Job:       j,
		DiedAt:    now,
		LastError: reason,
	}
	entryData, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	pipe := b.client.TxPipeline()
	pipe.HDel(ctx, activeKey(j.Queue), j.ID)
	pipe.Set(ctx, jobKey(j.ID), data, 0)
	pipe.ZAdd(ctx, deadKey(j.Queue), redis.Z{
		Score:  float64(now.UnixMilli()),
		Member: string(entryData),
	})
	pipe.Incr(ctx, failedKey(j.Queue))
	_, err = pipe.Exec(ctx)
	return err
}

func (b *RedisBroker) DeadLetterJobs(ctx context.Context, queue string, limit, offset int64) ([]*broker.DeadLetterEntry, error) {
	members, err := b.client.ZRevRangeByScore(ctx, deadKey(queue), &redis.ZRangeBy{
		Min:    "-inf",
		Max:    "+inf",
		Offset: offset,
		Count:  limit,
	}).Result()

	if err != nil {
		return nil, err
	}

	entries := make([]*broker.DeadLetterEntry, 0, len(members))
	for _, m := range members {
		var entry broker.DeadLetterEntry
		if err := json.Unmarshal([]byte(m), &entry); err != nil {
			continue
		}
		entries = append(entries, &entry)
	}
	return entries, nil
}

func (b *RedisBroker) RetryDeadJob(ctx context.Context, queue string, jobID string) error {
	members, err := b.client.ZRange(ctx, deadKey(queue), 0, -1).Result()
	if err != nil {
		return err
	}

	for _, m := range members {
		var entry broker.DeadLetterEntry
		if err := json.Unmarshal([]byte(m), &entry); err != nil {
			continue
		}
		if entry.Job.ID == jobID {
			b.client.ZRem(ctx, deadKey(queue), m)

			entry.Job.Attempt = 0
			entry.Job.State = job.StatePending
			entry.Job.LastError = ""
			entry.Job.FailedAt = nil
			entry.Job.UpdatedAt = time.Now().UTC()

			return b.Enqueue(ctx, entry.Job)
		}
	}

	return fmt.Errorf("dead job %s not found in queue %s", jobID, queue)
}

func (b *RedisBroker) PurgeDeadLetterQueue(ctx context.Context, queue string) (int64, error) {
	count, err := b.client.ZCard(ctx, deadKey(queue)).Result()
	if err != nil {
		return 0, err
	}
	if err := b.client.Del(ctx, deadKey(queue)).Err(); err != nil {
		return 0, err
	}
	return count, nil
}

func (b *RedisBroker) GetJob(ctx context.Context, jobID string) (*job.Job, error) {
	data, err := b.client.Get(ctx, jobKey(jobID)).Bytes()
	if err == redis.Nil {
		return nil, fmt.Errorf("job %s not found", jobID)
	}
	if err != nil {
		return nil, err
	}
	return job.Unmarshal(data)
}

func (b *RedisBroker) Stats(ctx context.Context, queue string) (*broker.QueueStats, error) {
	pipe := b.client.TxPipeline()

	pendingCmd := pipe.ZCard(ctx, pendingKey(queue))
	activeCmd := pipe.HLen(ctx, activeKey(queue))
	scheduledCmd := pipe.ZCard(ctx, scheduledKey(queue))
	deadCmd := pipe.ZCard(ctx, deadKey(queue))
	completedCmd := pipe.Get(ctx, completedKey(queue))
	failedCmd := pipe.Get(ctx, failedKey(queue))

	_, _ = pipe.Exec(ctx)

	completed, _ := completedCmd.Int64()
	failed, _ := failedCmd.Int64()

	return &broker.QueueStats{
		QueueName: queue,
		Pending:   pendingCmd.Val(),
		Active:    activeCmd.Val(),
		Scheduled: scheduledCmd.Val(),
		Dead:      deadCmd.Val(),
		Completed: completed,
		Failed:    failed,
	}, nil
}

func (b *RedisBroker) Heartbeat(ctx context.Context, workerID string, ttl time.Duration) error {
	return b.client.Set(ctx, fmt.Sprintf("worker:%s:heartbeat", workerID), time.Now().UTC().Unix(), ttl).Err()
}

func (b *RedisBroker) Ping(ctx context.Context) error {
	return b.client.Ping(ctx).Err()
}

func (b *RedisBroker) Close() error {
	return b.client.Close()
}

var _ broker.Broker = (*RedisBroker)(nil)

var _ = math.MaxFloat64
