// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

func TestInitializeWorkerRecoversRunsOnceAndCreatesStableBootID(t *testing.T) {
	ctx := context.Background()
	statePath := filepath.Join(t.TempDir(), "worker.db")
	store, err := OpenRunStore(statePath)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = store.AcceptRun(ctx, "old-run", "task-1", "nightly backup", "old-boot", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MarkRunStarted(ctx, "old-run", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	cfg, store, err := initializeWorker(ctx, Config{StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	record, err := store.GetRun(ctx, "old-run")
	if err != nil {
		t.Fatal(err)
	}
	if record.Status != RunStatusInterrupted {
		t.Fatalf("recovered run status = %q, want interrupted", record.Status)
	}
	if len(cfg.BootID) != 32 {
		t.Fatalf("boot ID length = %d, want 32 hex characters", len(cfg.BootID))
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	cfg2, store2, err := initializeWorker(ctx, Config{StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()
	if cfg2.BootID == cfg.BootID {
		t.Fatal("new worker process reused the previous boot ID")
	}
}

func TestRunRetriesConnectionFailuresUntilCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	connectCalls := 0
	waitCalls := 0
	cfg := Config{Credential: "worker-token", Concurrency: 4}
	err := runWith(
		ctx,
		cfg,
		func() []workerprotocol.WorkerExecutionRef { return nil },
		func(_ context.Context, got Config) (*Connection, error) {
			connectCalls++
			if got.Credential != cfg.Credential || got.Concurrency != cfg.Concurrency {
				t.Fatalf("connect received config %+v, want %+v", got, cfg)
			}
			return nil, errors.New("controller unavailable")
		},
		func(context.Context, *Connection, InventoryFunc) error {
			t.Fatal("session must not run when connect fails")
			return nil
		},
		func(_ context.Context, delay time.Duration) bool {
			waitCalls++
			if delay <= 0 {
				t.Fatalf("reconnect delay = %s, want positive delay", delay)
			}
			cancel()
			return false
		},
	)
	if err != nil {
		t.Fatalf("runWith returned %v, want nil after cancellation", err)
	}
	if connectCalls != 1 || waitCalls != 1 {
		t.Fatalf("connect calls = %d, wait calls = %d; want 1 each", connectCalls, waitCalls)
	}
}

func TestRunReconnectsAfterSessionEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	connectCalls := 0
	sessionCalls := 0
	waitCalls := 0
	err := runWith(
		ctx,
		Config{},
		nil,
		func(context.Context, Config) (*Connection, error) {
			connectCalls++
			return &Connection{}, nil
		},
		func(context.Context, *Connection, InventoryFunc) error {
			sessionCalls++
			return errors.New("controller disconnected")
		},
		func(context.Context, time.Duration) bool {
			waitCalls++
			cancel()
			return false
		},
	)
	if err != nil {
		t.Fatalf("runWith returned %v, want nil after cancellation", err)
	}
	if connectCalls != 1 || sessionCalls != 1 || waitCalls != 1 {
		t.Fatalf("calls: connect=%d session=%d wait=%d; want 1 each", connectCalls, sessionCalls, waitCalls)
	}
}

func TestReconnectDelayUsesBackoffCapAndRetryAfter(t *testing.T) {
	if got := reconnectDelay(0, 0); got < 800*time.Millisecond || got > 1200*time.Millisecond {
		t.Fatalf("first reconnect delay = %s, want roughly 1s", got)
	}
	if got := reconnectDelay(20, 0); got > reconnectMaximumDelay*12/10 {
		t.Fatalf("capped reconnect delay = %s, exceeds jittered maximum", got)
	}
	retryAfter := 45 * time.Second
	if got := reconnectDelay(0, retryAfter); got != retryAfter {
		t.Fatalf("retry-after delay = %s, want %s", got, retryAfter)
	}
}

func TestRunStopsWhenControllerExplicitlyDisablesRetry(t *testing.T) {
	ctx := context.Background()
	connectCalls := 0
	waitCalls := 0
	err := runWith(
		ctx,
		Config{},
		nil,
		func(context.Context, Config) (*Connection, error) {
			connectCalls++
			return &Connection{}, nil
		},
		func(context.Context, *Connection, InventoryFunc) error {
			return &ControllerShutdownError{Code: "credential_revoked", Message: "worker credential revoked", Retry: false}
		},
		func(context.Context, time.Duration) bool {
			waitCalls++
			return true
		},
	)
	if err == nil {
		t.Fatal("runWith returned nil, want controller shutdown error")
	}
	if connectCalls != 1 || waitCalls != 0 {
		t.Fatalf("calls: connect=%d wait=%d; want connect=1 wait=0", connectCalls, waitCalls)
	}
}
