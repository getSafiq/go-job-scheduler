package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata" // Keep IANA locations available in the minimal runtime image.

	"github.com/getSafiq/go-job-scheduler/internal/api"
	"github.com/getSafiq/go-job-scheduler/internal/lock"
	"github.com/getSafiq/go-job-scheduler/internal/scheduler"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	addr := envOr("SCHEDULER_ADDR", ":8080")
	nodeID := os.Getenv("SCHEDULER_NODE_ID")
	redisAddr := os.Getenv("SCHEDULER_REDIS_ADDR")
	redisPass := os.Getenv("SCHEDULER_REDIS_PASSWORD")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var leaderLock lock.LeaderLock
	if redisAddr != "" {
		rl, err := lock.NewRedisLock(ctx, redisAddr, redisPass, "scheduler:leader-lock")
		if err != nil {
			logger.Error("failed to connect to Redis leader lock", "addr", redisAddr, "error", err)
			os.Exit(1)
		}
		defer func() { _ = rl.Close() }()
		leaderLock = rl
		logger.Info("using distributed Redis leader lock", "addr", redisAddr)
	} else {
		leaderLock = lock.NewMemoryLock()
		logger.Info("using in-memory leader lock (set SCHEDULER_REDIS_ADDR for multi-node election)")
	}

	sched := scheduler.New(scheduler.Config{
		NodeID:       nodeID,
		LockTTL:      10 * time.Second,
		TickInterval: 500 * time.Millisecond,
	}, leaderLock, logger)
	sched.Start(ctx)

	httpSrv := &http.Server{
		Addr:         addr,
		Handler:      api.NewRouter(sched),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		logger.Info("job scheduler listening", "addr", addr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down scheduler")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
	sched.Wait()
	logger.Info("scheduler stopped cleanly")
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
