package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// TaskType distinguishes Stage-1 discussion/review tasks from Stage-2 implementation tasks.
type TaskType string

const (
	TaskReviewIssue  TaskType = "review_issue"
	TaskReplyComment TaskType = "reply_comment"
	TaskAutoDev      TaskType = "auto_dev"
	TaskArchiveIssue TaskType = "archive_issue"
)

// DevTask represents a Linear event queued for Antigravity to process directly.
type DevTask struct {
	TaskType        TaskType `json:"task_type"`
	DedupKey        string   `json:"dedup_key,omitempty"`
	IssueID         string   `json:"issue_id"`
	Identifier      string   `json:"identifier"`
	TeamID          string   `json:"team_id"`
	Title           string   `json:"title"`
	Description     string   `json:"description"`
	IssueState      string   `json:"issue_state,omitempty"`
	IssueStateType  string   `json:"issue_state_type,omitempty"`
	CommentID       string   `json:"comment_id,omitempty"`
	ParentCommentID string   `json:"parent_comment_id,omitempty"`
	CommentBody     string   `json:"comment_body,omitempty"`
	URL             string   `json:"url"`
	BranchName      string   `json:"branch_name,omitempty"`
	EnqueuedAt      string   `json:"enqueued_at"`
}

// DevQueue isolates task queueing behind an interface (Redis Sentinel in K8s, in-memory in tests).
type DevQueue interface {
	Enqueue(ctx context.Context, task DevTask) (bool, error)
	Pop(ctx context.Context) (*DevTask, error)
	Length(ctx context.Context) (int64, error)
	Close() error
}

// RedisSentinelQueue stores auto-dev tasks in Redis Sentinel with 24h per-issue deduplication.
type RedisSentinelQueue struct {
	client   *redis.Client
	queueKey string
	dedupTTL time.Duration
}

func NewRedisSentinelQueue(masterName string, sentinelAddrs []string, password, queueKey string) (*RedisSentinelQueue, error) {
	if queueKey == "" {
		queueKey = "azurlane:dev:queue"
	}
	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:    masterName,
		SentinelAddrs: sentinelAddrs,
		Password:      password,
		DialTimeout:   5 * time.Second,
		ReadTimeout:   3 * time.Second,
		WriteTimeout:  3 * time.Second,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("redis sentinel ping failed: %w", err)
	}
	return &RedisSentinelQueue{
		client:   client,
		queueKey: queueKey,
		dedupTTL: 24 * time.Hour,
	}, nil
}

func taskDedupToken(task DevTask) string {
	if task.DedupKey != "" {
		return task.DedupKey
	}
	if task.TaskType == TaskReplyComment && task.CommentID != "" {
		return fmt.Sprintf("comment:%s", task.CommentID)
	}
	if task.TaskType == TaskArchiveIssue {
		// Allow re-archiving if an issue is reopened and closed again later in the same day.
		return fmt.Sprintf("archive:%s:%d", task.IssueID, time.Now().UTC().Unix()/60)
	}
	t := task.TaskType
	if t == "" {
		t = TaskAutoDev
	}
	return fmt.Sprintf("%s:%s", t, task.IssueID)
}

func (q *RedisSentinelQueue) Enqueue(ctx context.Context, task DevTask) (bool, error) {
	if task.TaskType == "" {
		task.TaskType = TaskAutoDev
	}
	dedupKey := fmt.Sprintf("%s:dedup:%s", q.queueKey, taskDedupToken(task))
	ok, err := q.client.SetNX(ctx, dedupKey, task.Identifier, q.dedupTTL).Result()
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	if task.EnqueuedAt == "" {
		task.EnqueuedAt = time.Now().UTC().Format(time.RFC3339)
	}
	raw, err := json.Marshal(task)
	if err != nil {
		return false, err
	}
	if err := q.client.RPush(ctx, q.queueKey, raw).Err(); err != nil {
		_ = q.client.Del(ctx, dedupKey).Err()
		return false, err
	}
	return true, nil
}

func (q *RedisSentinelQueue) Pop(ctx context.Context) (*DevTask, error) {
	raw, err := q.client.LPop(ctx, q.queueKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var task DevTask
	if err := json.Unmarshal(raw, &task); err != nil {
		return nil, err
	}
	return &task, nil
}

func (q *RedisSentinelQueue) Length(ctx context.Context) (int64, error) {
	return q.client.LLen(ctx, q.queueKey).Result()
}

func (q *RedisSentinelQueue) Close() error {
	return q.client.Close()
}

// MemoryQueue is a thread-safe in-memory DevQueue for unit tests and local fallback.
type MemoryQueue struct {
	mu    sync.Mutex
	items []DevTask
	seen  map[string]struct{}
}

func NewMemoryQueue() *MemoryQueue {
	return &MemoryQueue{seen: make(map[string]struct{})}
}

func (m *MemoryQueue) Enqueue(_ context.Context, task DevTask) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if task.TaskType == "" {
		task.TaskType = TaskAutoDev
	}
	token := taskDedupToken(task)
	if _, exists := m.seen[token]; exists {
		return false, nil
	}
	if task.EnqueuedAt == "" {
		task.EnqueuedAt = time.Now().UTC().Format(time.RFC3339)
	}
	m.seen[token] = struct{}{}
	m.items = append(m.items, task)
	return true, nil
}

func (m *MemoryQueue) Pop(_ context.Context) (*DevTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.items) == 0 {
		return nil, nil
	}
	head := m.items[0]
	m.items = m.items[1:]
	return &head, nil
}

func (m *MemoryQueue) Length(_ context.Context) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return int64(len(m.items)), nil
}

func (m *MemoryQueue) Close() error {
	return nil
}
