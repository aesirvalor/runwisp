// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

const (
	reconnectInitialDelay = time.Second
	reconnectMaximumDelay = 30 * time.Second
)

// Run keeps the standalone worker alive until its context is canceled. It
// retries transient connection failures and unexpected session termination.
// A controller:goodbye with retry=false is treated as an intentional stop.
func Run(ctx context.Context, cfg Config, inventory InventoryFunc) error {
	if cfg.ControllerURL == nil || cfg.Credential == "" || !validWorkerID(cfg.WorkerID) {
		return fmt.Errorf("worker lifecycle requires a valid worker ID, controller URL, and credential")
	}
	logger, logErr := NewWorkerLogger(cfg.LogDirectory, cfg.LogLevel)
	if logger == nil {
		return fmt.Errorf("initialize worker diagnostic logger: %w", logErr)
	}
	defer logger.Close()
	if logErr != nil {
		logger.Error(fmt.Errorf("initialize worker diagnostic logger; using stderr fallback: %w", logErr))
	}
	logger.Info(fmt.Sprintf("worker starting workerId=%s", cfg.WorkerID))

	cfg, store, err := initializeWorker(ctx, cfg)
	if err != nil {
		return fmt.Errorf("initialize worker state: %w", err)
	}
	manager, err := NewManager(ctx, store, cfg.BootID, cfg.Concurrency, logger)
	if err != nil {
		_ = store.Close()
		return fmt.Errorf("initialize worker execution manager: %w", err)
	}
	defer manager.Close()
	defer func() {
		if err := store.Close(); err != nil {
			logger.Error(fmt.Errorf("close worker state database: %w", err))
		}
	}()

	if inventory == nil {
		inventory = manager.InventorySnapshot
	}
	return runWithLogger(ctx, cfg, inventory, Connect, func(ctx context.Context, conn *Connection, inventory InventoryFunc) error {
		conn.RunStore = store
		conn.Manager = manager
		return conn.Run(ctx, inventory)
	}, waitReconnect, logger)
}

type connectFunc func(context.Context, Config) (*Connection, error)
type sessionFunc func(context.Context, *Connection, InventoryFunc) error
type reconnectWaitFunc func(context.Context, time.Duration) bool

func runWith(
	ctx context.Context,
	cfg Config,
	inventory InventoryFunc,
	connect connectFunc,
	runSession sessionFunc,
	wait reconnectWaitFunc,
) error {
	return runWithLogger(ctx, cfg, inventory, connect, runSession, wait, nil)
}

func runWithLogger(
	ctx context.Context,
	cfg Config,
	inventory InventoryFunc,
	connect connectFunc,
	runSession sessionFunc,
	wait reconnectWaitFunc,
	logger *WorkerLogger,
) error {
	if inventory == nil {
		inventory = func() []workerprotocol.WorkerExecutionRef {
			return []workerprotocol.WorkerExecutionRef{}
		}
	}

	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}

		conn, err := connect(ctx, cfg)
		connectedAt := time.Time{}
		if err == nil {
			connectedAt = time.Now()
			if logger != nil {
				logger.Info(fmt.Sprintf("connected to controller workerId=%s sessionId=%s", cfg.WorkerID, conn.Welcome.SessionID))
			}
			err = runSession(ctx, conn, inventory)
			_ = conn.Close()
		} else if logger != nil {
			logger.Error(fmt.Errorf("controller connection failed: %w", err))
		}

		if ctx.Err() != nil {
			return nil
		}

		var retryAfter time.Duration
		if shutdown, ok := err.(*ControllerShutdownError); ok {
			if !shutdown.Retry {
				return fmt.Errorf("controller requested worker shutdown: %w", shutdown)
			}
			if shutdown.RetryAfterMs > 0 {
				retryAfter = time.Duration(shutdown.RetryAfterMs) * time.Millisecond
			}
		}

		if err != nil {
			if logger != nil {
				logger.Error(fmt.Errorf("worker controller session ended: %w", err))
			}
		} else if logger != nil {
			logger.Warn("worker controller session ended without an error")
		}

		// A session that stayed healthy for a while earns a fresh backoff
		// window; rapid connect/disconnect cycles continue backing off.
		if !connectedAt.IsZero() && time.Since(connectedAt) >= time.Minute {
			attempt = 0
		}
		delay := reconnectDelay(attempt, retryAfter)
		attempt++
		if !wait(ctx, delay) {
			return nil
		}
	}
}

func reconnectDelay(attempt int, retryAfter time.Duration) time.Duration {
	delay := reconnectInitialDelay
	for i := 0; i < attempt && delay < reconnectMaximumDelay; i++ {
		delay *= 2
	}
	if delay > reconnectMaximumDelay {
		delay = reconnectMaximumDelay
	}

	// Add +/-20% jitter so a fleet does not reconnect in lockstep.
	jitter := 0.8 + rand.Float64()*0.4
	delay = time.Duration(float64(delay) * jitter)
	if retryAfter > delay {
		delay = retryAfter
	}
	return delay
}

func waitReconnect(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// initializeWorker opens durable state and reconciles stale executions exactly
// once per process, before the first Controller connection attempt.
func initializeWorker(ctx context.Context, cfg Config) (Config, *RunStore, error) {
	if cfg.StatePath == "" {
		return cfg, nil, fmt.Errorf("worker state database path is required")
	}
	if cfg.BootID == "" {
		bootID, err := newBootID()
		if err != nil {
			return cfg, nil, fmt.Errorf("generate worker boot ID: %w", err)
		}
		cfg.BootID = bootID
	}
	store, err := OpenRunStore(cfg.StatePath)
	if err != nil {
		return cfg, nil, err
	}
	if _, err := store.RecoverAfterRestart(ctx, time.Now().UTC()); err != nil {
		_ = store.Close()
		return cfg, nil, fmt.Errorf("recover unfinished worker runs: %w", err)
	}
	return cfg, store, nil
}
