package scheduler

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/getSafiq/go-job-scheduler/internal/cron"
	"github.com/getSafiq/go-job-scheduler/internal/lock"
)

var (
	ErrJobNotFound = errors.New("job not found")
	ErrInvalidJob  = errors.New("invalid job definition")
)

// Job represents a scheduled task dispatched via HTTP webhook or custom executor.
type Job struct {
	ID           string        `json:"id"`
	Name         string        `json:"name"`
	Schedule     string        `json:"schedule"`
	Timezone     string        `json:"timezone,omitempty"`
	WebhookURL   string        `json:"webhook_url,omitempty"`
	Payload      string        `json:"payload,omitempty"`
	MaxRetries   int           `json:"max_retries"`
	RetryBackoff time.Duration `json:"retry_backoff_ns"`
	Timeout      time.Duration `json:"timeout_ns"`
	Enabled      bool          `json:"enabled"`
	CreatedAt    time.Time     `json:"created_at"`
	NextRun      time.Time     `json:"next_run"`
	LastRun      *time.Time    `json:"last_run,omitempty"`
	LastStatus   string        `json:"last_status"`

	parsed   cron.Schedule
	executor func(ctx context.Context, job Job) error
}

// RunRecord captures the outcome of a single job execution attempt.
type RunRecord struct {
	RunID      string    `json:"run_id"`
	JobID      string    `json:"job_id"`
	JobName    string    `json:"job_name"`
	NodeID     string    `json:"node_id"`
	Attempt    int       `json:"attempt"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	DurationMs int64     `json:"duration_ms"`
	Status     string    `json:"status"` // "succeeded" | "failed"
	Error      string    `json:"error,omitempty"`
}

// LeaderInfo summarizes cluster leadership from this node's perspective.
type LeaderInfo struct {
	NodeID   string `json:"node_id"`
	IsLeader bool   `json:"is_leader"`
	LeaderID string `json:"leader_id"`
}

// Config controls scheduler timing and leadership lease behavior.
type Config struct {
	NodeID       string
	LockTTL      time.Duration
	TickInterval time.Duration
	MaxHistory   int
}

// Scheduler coordinates leader election, cron dispatch, retries, and run history.
type Scheduler struct {
	cfg        Config
	lock       lock.LeaderLock
	httpClient *http.Client
	logger     *slog.Logger

	mu       sync.RWMutex
	jobs     map[string]*Job
	runs     []RunRecord
	isLeader atomic.Bool
	wg       sync.WaitGroup
}

// New creates a Scheduler instance.
func New(cfg Config, leaderLock lock.LeaderLock, logger *slog.Logger) *Scheduler {
	if cfg.NodeID == "" {
		cfg.NodeID = "node-" + shortID()
	}
	if cfg.LockTTL <= 0 {
		cfg.LockTTL = 10 * time.Second
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 500 * time.Millisecond
	}
	if cfg.MaxHistory <= 0 {
		cfg.MaxHistory = 200
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{
		cfg:        cfg,
		lock:       leaderLock,
		httpClient: &http.Client{Timeout: 15 * time.Second},
		logger:     logger,
		jobs:       make(map[string]*Job),
	}
}

// AddJob validates and registers a new cron job.
func (s *Scheduler) AddJob(job Job) (Job, error) {
	if job.Name == "" {
		return Job{}, fmt.Errorf("%w: name is required", ErrInvalidJob)
	}
	// An empty zone means UTC. "Local" would vary between scheduler nodes.
	loc, err := time.LoadLocation(job.Timezone)
	if err != nil || job.Timezone == "Local" {
		return Job{}, fmt.Errorf("%w: invalid timezone %q", ErrInvalidJob, job.Timezone)
	}
	parsed, err := cron.ParseInLocation(job.Schedule, loc)
	if err != nil {
		return Job{}, fmt.Errorf("%w: %v", ErrInvalidJob, err)
	}
	if job.WebhookURL == "" && job.executor == nil {
		return Job{}, fmt.Errorf("%w: webhook_url is required", ErrInvalidJob)
	}
	now := time.Now().UTC()
	if job.ID == "" {
		job.ID = shortID()
	}
	if job.MaxRetries < 0 {
		job.MaxRetries = 0
	}
	if job.RetryBackoff <= 0 {
		job.RetryBackoff = time.Second
	}
	if job.Timeout <= 0 {
		job.Timeout = 10 * time.Second
	}
	job.Enabled = true
	job.CreatedAt = now
	job.NextRun = parsed.Next(now)
	job.LastStatus = "pending"
	job.parsed = parsed

	s.mu.Lock()
	copyJob := job
	s.jobs[job.ID] = &copyJob
	s.mu.Unlock()
	return job, nil
}

// AddFuncJob registers a job backed by an in-process Go function (ideal for embedded use and tests).
func (s *Scheduler) AddFuncJob(name, schedule string, maxRetries int, backoff time.Duration, fn func(context.Context, Job) error) (Job, error) {
	return s.AddJob(Job{
		Name:         name,
		Schedule:     schedule,
		MaxRetries:   maxRetries,
		RetryBackoff: backoff,
		executor:     fn,
	})
}

// ListJobs returns all jobs sorted by NextRun ascending.
func (s *Scheduler) ListJobs() []Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		out = append(out, *j)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].NextRun.Before(out[j].NextRun)
	})
	return out
}

// GetJob fetches a job by ID.
func (s *Scheduler) GetJob(id string) (Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	return *j, nil
}

// DeleteJob removes a job by ID.
func (s *Scheduler) DeleteJob(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.jobs[id]; !ok {
		return ErrJobNotFound
	}
	delete(s.jobs, id)
	return nil
}

// ListRuns returns recent execution history newest-first.
func (s *Scheduler) ListRuns(jobID string, limit int) []RunRecord {
	if limit <= 0 {
		limit = 50
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []RunRecord
	for i := len(s.runs) - 1; i >= 0 && len(out) < limit; i-- {
		if jobID != "" && s.runs[i].JobID != jobID {
			continue
		}
		out = append(out, s.runs[i])
	}
	return out
}

// LeaderStatus reports whether this node holds the leader lease and who the current leader is.
func (s *Scheduler) LeaderStatus(ctx context.Context) LeaderInfo {
	holder, _ := s.lock.Holder(ctx)
	return LeaderInfo{
		NodeID:   s.cfg.NodeID,
		IsLeader: s.isLeader.Load(),
		LeaderID: holder,
	}
}

// TriggerNow executes a job immediately outside its cron cadence.
func (s *Scheduler) TriggerNow(ctx context.Context, id string) (RunRecord, error) {
	s.mu.RLock()
	j, ok := s.jobs[id]
	if !ok {
		s.mu.RUnlock()
		return RunRecord{}, ErrJobNotFound
	}
	snapshot := *j
	s.mu.RUnlock()

	rec := s.executeWithRetries(ctx, snapshot)
	return rec, nil
}

// Start runs the leader-election and dispatch loops until ctx is canceled.
func (s *Scheduler) Start(ctx context.Context) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runLoop(ctx)
	}()
}

// Wait blocks until the scheduler loop and all in-flight jobs finish.
func (s *Scheduler) Wait() {
	s.wg.Wait()
}

func (s *Scheduler) runLoop(ctx context.Context) {
	renewInterval := s.cfg.LockTTL / 3
	if renewInterval < 50*time.Millisecond {
		renewInterval = 50 * time.Millisecond
	}
	leaseTicker := time.NewTicker(renewInterval)
	dispatchTicker := time.NewTicker(s.cfg.TickInterval)
	defer leaseTicker.Stop()
	defer dispatchTicker.Stop()

	// Try acquiring leadership immediately on startup.
	s.tryLeadership(ctx)

	for {
		select {
		case <-ctx.Done():
			if s.isLeader.Swap(false) {
				relCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = s.lock.Release(relCtx, s.cfg.NodeID)
				cancel()
			}
			return
		case <-leaseTicker.C:
			s.tryLeadership(ctx)
		case <-dispatchTicker.C:
			if s.isLeader.Load() {
				s.dispatchDue(ctx)
			}
		}
	}
}

func (s *Scheduler) tryLeadership(ctx context.Context) {
	if s.isLeader.Load() {
		ok, err := s.lock.Renew(ctx, s.cfg.NodeID, s.cfg.LockTTL)
		if err != nil || !ok {
			s.isLeader.Store(false)
			s.logger.Warn("lost scheduler leadership", "node_id", s.cfg.NodeID, "error", err)
		}
		return
	}
	ok, err := s.lock.Acquire(ctx, s.cfg.NodeID, s.cfg.LockTTL)
	if err == nil && ok {
		s.isLeader.Store(true)
		s.logger.Info("acquired scheduler leadership", "node_id", s.cfg.NodeID)
	}
}

func (s *Scheduler) dispatchDue(ctx context.Context) {
	now := time.Now().UTC()
	var due []Job

	s.mu.Lock()
	for _, j := range s.jobs {
		if j.Enabled && !j.NextRun.IsZero() && !now.Before(j.NextRun) {
			j.NextRun = j.parsed.Next(now)
			due = append(due, *j)
		}
	}
	s.mu.Unlock()

	for _, job := range due {
		s.wg.Add(1)
		go func(j Job) {
			defer s.wg.Done()
			s.executeWithRetries(ctx, j)
		}(job)
	}
}

func (s *Scheduler) executeWithRetries(ctx context.Context, job Job) RunRecord {
	var lastRec RunRecord
	attempts := job.MaxRetries + 1
	backoff := job.RetryBackoff

	for attempt := 1; attempt <= attempts; attempt++ {
		start := time.Now().UTC()
		runCtx, cancel := context.WithTimeout(ctx, job.Timeout)
		err := s.runOnce(runCtx, job)
		cancel()
		finish := time.Now().UTC()

		rec := RunRecord{
			RunID:      shortID(),
			JobID:      job.ID,
			JobName:    job.Name,
			NodeID:     s.cfg.NodeID,
			Attempt:    attempt,
			StartedAt:  start,
			FinishedAt: finish,
			DurationMs: finish.Sub(start).Milliseconds(),
			Status:     "succeeded",
		}
		if err != nil {
			rec.Status = "failed"
			rec.Error = err.Error()
		}
		s.recordRun(job.ID, rec)
		lastRec = rec

		if err == nil {
			return rec
		}
		if attempt < attempts {
			select {
			case <-ctx.Done():
				return rec
			case <-time.After(backoff):
				backoff *= 2
			}
		}
	}
	return lastRec
}

func (s *Scheduler) runOnce(ctx context.Context, job Job) error {
	if job.executor != nil {
		return job.executor(ctx, job)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, job.WebhookURL, bytes.NewBufferString(job.Payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Scheduler-Job-ID", job.ID)
	req.Header.Set("X-Scheduler-Node-ID", s.cfg.NodeID)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (s *Scheduler) recordRun(jobID string, rec RunRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j, ok := s.jobs[jobID]; ok {
		t := rec.FinishedAt
		j.LastRun = &t
		j.LastStatus = rec.Status
	}
	s.runs = append(s.runs, rec)
	if len(s.runs) > s.cfg.MaxHistory {
		s.runs = s.runs[len(s.runs)-s.cfg.MaxHistory:]
	}
}

func shortID() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
