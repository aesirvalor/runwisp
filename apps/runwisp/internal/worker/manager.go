// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"io"
	"log"
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"time"

	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

// Manager owns all process state for one Worker process. It is deliberately
// independent of WebSocket sessions so a reconnect cannot restart a process.
type Manager struct {
	store       *RunStore
	bootID      string
	concurrency int
	ctx         context.Context
	cancel      context.CancelFunc

	mu     sync.Mutex
	active map[string]context.CancelFunc
	session *Connection
	wg     sync.WaitGroup
}

func NewManager(parent context.Context, store *RunStore, bootID string, concurrency int) (*Manager, error) {
	if parent == nil || store == nil || bootID == "" || concurrency < 1 {
		return nil, fmt.Errorf("manager requires a context, run store, boot ID, and positive concurrency")
	}
	ctx, cancel := context.WithCancel(parent)
	return &Manager{
		store: store, bootID: bootID, concurrency: concurrency,
		ctx: ctx, cancel: cancel, active: make(map[string]context.CancelFunc),
	}, nil
}

func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.cancel()
	m.mu.Lock()
	for _, cancel := range m.active {
		cancel()
	}
	m.mu.Unlock()
	m.wg.Wait()
}

// ActiveCount returns the number of processes currently occupying slots.
func (m *Manager) AttachSession(conn *Connection) {
	m.mu.Lock()
	m.session = conn
	m.mu.Unlock()
}

func (m *Manager) DetachSession(conn *Connection) {
	m.mu.Lock()
	if m.session == conn {
		m.session = nil
	}
	m.mu.Unlock()
}

func (m *Manager) writeEnvelope(ctx context.Context, messageType string, payload any) error {
	m.mu.Lock()
	conn := m.session
	m.mu.Unlock()
	if conn == nil {
		return fmt.Errorf("worker controller session is not connected")
	}
	return conn.writeEnvelope(ctx, messageType, payload)
}

func (m *Manager) ActiveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.active)
}

// Inventory returns the durable active run inventory for worker heartbeats.
func (m *Manager) Inventory(ctx context.Context) ([]workerprotocol.WorkerExecutionRef, error) {
	runs, err := m.store.ListActiveRuns(ctx)
	if err != nil {
		return nil, err
	}
	refs := make([]workerprotocol.WorkerExecutionRef, 0, len(runs))
	for _, run := range runs {
		refs = append(refs, workerprotocol.WorkerExecutionRef{
			ExecutionID: run.RunID, Status: string(run.Status),
		})
	}
	return refs, nil
}

func (m *Manager) InventorySnapshot() []workerprotocol.WorkerExecutionRef {
	refs, err := m.Inventory(context.Background())
	if err != nil {
		log.Printf("read worker execution inventory: %v", err)
		return []workerprotocol.WorkerExecutionRef{}
	}
	return refs
}

// ReplayPendingOutput resends durable output after a new Controller session
// is established. Sequence numbers let the Controller deduplicate any chunks
// that were sent before the previous connection dropped.
func (m *Manager) ReplayPendingOutput(ctx context.Context, conn *Connection) error {
	runIDs, err := m.store.ListRunsWithPendingOutput(ctx)
	if err != nil {
		return err
	}
	for _, runID := range runIDs {
		chunks, err := m.store.ListPendingOutput(ctx, runID, 256)
		if err != nil {
			return err
		}
		for _, chunk := range chunks {
			if err := conn.writeEnvelope(ctx, "execution:output", workerprotocol.WorkerExecutionOutput{
				RunID: chunk.RunID, Sequence: chunk.Sequence,
				Stream: workerprotocol.Stream(chunk.Stream), Data: string(chunk.Data),
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *Manager) Cancel(runID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	cancel, ok := m.active[runID]
	if ok { cancel() }
	return ok
}

func (m *Manager) handleDispatch(ctx context.Context, conn *Connection, dispatch workerprotocol.WorkerExecutionDispatch) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Resolve duplicates before checking capacity: a duplicate never consumes
	// another slot and must replay the existing durable state.
	existing, err := m.store.GetRun(ctx, dispatch.RunID)
	if err == nil {
		if existing.TaskID != dispatch.TaskID {
			return conn.rejectDispatch(ctx, dispatch.RunID, dispatch.TaskID, "run_id_conflict", "runId is already associated with another task")
		}
		return replayRunState(ctx, conn, existing)
	}
	if !errors.Is(err, ErrRunNotFound) {
		return fmt.Errorf("check existing worker run %q: %w", dispatch.RunID, err)
	}
	if len(m.active) >= m.concurrency {
		return conn.rejectDispatch(ctx, dispatch.RunID, dispatch.TaskID, "worker_busy", "worker execution capacity is full")
	}

	acceptedAt := time.Now().UTC()
	record, created, err := m.store.AcceptRun(ctx, dispatch.RunID, dispatch.TaskID, dispatch.TaskName, m.bootID, acceptedAt)
	if err != nil {
		if errors.Is(err, ErrRunIDConflict) {
			return conn.rejectDispatch(ctx, dispatch.RunID, dispatch.TaskID, "run_id_conflict", "runId is already associated with another task")
		}
		return fmt.Errorf("persist dispatched run %q: %w", dispatch.RunID, err)
	}
	if !created {
		return replayRunState(ctx, conn, &record)
	}

	runCtx, cancel := context.WithCancel(m.ctx)
	m.active[dispatch.RunID] = cancel
	m.wg.Add(1)

	// Acceptance is durable before this acknowledgement. Even if the socket
	// write fails, the accepted process still runs and is not replayed.
	writeErr := conn.writeEnvelope(ctx, "execution:accepted", workerprotocol.WorkerExecutionAccepted{
		RunID: dispatch.RunID, TaskID: dispatch.TaskID, AcceptedAtMs: record.AcceptedAt.UnixMilli(),
	})
	go func() {
		defer m.wg.Done()
		defer func() {
			cancel()
			m.mu.Lock()
			delete(m.active, dispatch.RunID)
			m.mu.Unlock()
		}()
		m.execute(runCtx, dispatch)
	}()
	return writeErr
}

func replayRunState(ctx context.Context, conn *Connection, record *RunRecord) error {
	switch record.Status {
	case RunStatusAccepted:
		return conn.writeEnvelope(ctx, "execution:accepted", workerprotocol.WorkerExecutionAccepted{
			RunID: record.RunID, TaskID: record.TaskID, AcceptedAtMs: record.AcceptedAt.UnixMilli(),
		})
	case RunStatusRunning:
		if record.StartedAt == nil {
			return fmt.Errorf("running worker run %q has no started timestamp", record.RunID)
		}
		return conn.writeEnvelope(ctx, "execution:started", workerprotocol.WorkerExecutionStarted{
			RunID: record.RunID, TaskID: record.TaskID, StartedAtMs: record.StartedAt.UnixMilli(),
		})
	default:
		if !isTerminalRunStatus(record.Status) || record.FinishedAt == nil {
			return fmt.Errorf("worker run %q has invalid durable status %q", record.RunID, record.Status)
		}
		var exitCode int
		if record.ExitCode != nil {
			exitCode = *record.ExitCode
		}
		return conn.writeEnvelope(ctx, "execution:completed", workerprotocol.WorkerExecutionCompleted{
			RunID: record.RunID, TaskID: record.TaskID,
			FinishedAtMs: record.FinishedAt.UnixMilli(), Status: workerprotocol.Status(record.Status),
			ExitCode: exitCode, LastOutputSequence: record.LastOutputSequence, Error: record.Error,
		})
	}
}

func (m *Manager) execute(ctx context.Context, dispatch workerprotocol.WorkerExecutionDispatch) {
	command := exec.Command("bash", "-c", dispatch.Script)
	command.Dir = dispatch.WorkingDirectory
	configureProcess(command)

	stdout, err := command.StdoutPipe()
	if err != nil {
		m.finishWithoutStart(ctx, dispatch, fmt.Errorf("create stdout pipe: %w", err))
		return
	}
	stderr, err := command.StderrPipe()
	if err != nil {
		m.finishWithoutStart(ctx, conn, dispatch, fmt.Errorf("create stderr pipe: %w", err))
		return
	}
	if err := command.Start(); err != nil {
		m.finishWithoutStart(ctx, conn, dispatch, fmt.Errorf("start bash: %w", err))
		return
	}

	startedAt := time.Now()
	if err := m.store.MarkRunStarted(context.Background(), dispatch.RunID, startedAt); err != nil {
		killProcessTree(command)
		_ = command.Wait()
		return
	}
	_ = m.writeEnvelope(context.Background(), "execution:started", workerprotocol.WorkerExecutionStarted{
		RunID: dispatch.RunID, TaskID: dispatch.TaskID, StartedAtMs: startedAt.UnixMilli(),
	})

	outputErr := make(chan error, 2)
	var readers sync.WaitGroup
	readers.Add(2)
	go func() { defer readers.Done(); outputErr <- persistOutput(m, m.store, dispatch.RunID, "stdout", stdout) }()
	go func() { defer readers.Done(); outputErr <- persistOutput(ctx, m.store, conn, dispatch.RunID, "stderr", stderr) }()

	var taskTimeout time.Duration
	if dispatch.TimeoutMs > 0 {
		taskTimeout = time.Duration(dispatch.TimeoutMs) * time.Millisecond
	}
	deadline, deadlineErr := calculateExecutionDeadline(startedAt, taskTimeout, time.Local)
	if deadlineErr != nil {
		killProcessTree(command)
		return
	}
	timer := time.NewTimer(time.Until(deadline.at))
	defer timer.Stop()

	waitDone := make(chan error, 1)
	go func() { waitDone <- command.Wait() }()

	var waitErr error
	status := RunStatusFailed
	message := ""
	finished := false
	outputReadersDone := 0
	for !finished {
		select {
		case waitErr = <-waitDone:
			if waitErr == nil {
				status = RunStatusSucceeded
			} else {
				var exitErr *exec.ExitError
				if errors.As(waitErr, &exitErr) {
					message = fmt.Sprintf("bash exited with status %d", exitErr.ExitCode())
				} else {
					message = waitErr.Error()
				}
			}
			finished = true
		case <-timer.C:
			status = RunStatusTimedOut
			message = string(deadline.reason)
			killProcessTree(command)
			waitErr = <-waitDone
			finished = true
		case <-ctx.Done():
			status = RunStatusCancelled
			message = "worker is shutting down or execution was cancelled"
			killProcessTree(command)
			waitErr = <-waitDone
			finished = true
		case readErr := <-outputErr:
			outputReadersDone++
			if readErr != nil {
				status = RunStatusFailed
				message = fmt.Sprintf("persist execution output: %v", readErr)
				killProcessTree(command)
				waitErr = <-waitDone
				finished = true
			}
		}
	}
	readers.Wait()
	for i := outputReadersDone; i < 2; i++ {
		if readErr := <-outputErr; readErr != nil && message == "" {
			status = RunStatusFailed
			message = fmt.Sprintf("persist execution output: %v", readErr)
		}
	}

	record, err := m.store.GetRun(context.Background(), dispatch.RunID)
	if err != nil {
		return
	}
	finishedAt := time.Now().UTC()
	var exitCode *int
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			code := exitErr.ExitCode()
			exitCode = &code
		}
	}
	if err := m.store.MarkRunCompleted(context.Background(), dispatch.RunID, status, finishedAt, exitCode, message, record.LastOutputSequence); err != nil {
		return
	}
	_ = m.writeEnvelope(context.Background(), "execution:completed", workerprotocol.WorkerExecutionCompleted{
		RunID: dispatch.RunID, TaskID: dispatch.TaskID, FinishedAtMs: finishedAt.UnixMilli(),
		Status: workerprotocol.Status(status), ExitCode: valueOrZero(exitCode),
		LastOutputSequence: record.LastOutputSequence, Error: message,
	})
}

func (m *Manager) finishWithoutStart(ctx context.Context, dispatch workerprotocol.WorkerExecutionDispatch, cause error) {
	now := time.Now().UTC()
	record, err := m.store.GetRun(context.Background(), dispatch.RunID)
	if err != nil {
		return
	}
	_ = m.store.MarkRunCompleted(context.Background(), dispatch.RunID, RunStatusFailed, now, nil, cause.Error(), record.LastOutputSequence)
	_ = conn.writeEnvelope(context.Background(), "execution:completed", workerprotocol.WorkerExecutionCompleted{
		RunID: dispatch.RunID, TaskID: dispatch.TaskID, FinishedAtMs: now.UnixMilli(),
		Status: workerprotocol.StatusFailed, LastOutputSequence: record.LastOutputSequence, Error: cause.Error(),
	})
}

func valueOrZero(value *int) int {
	if value == nil {
		return 0
	}
	return *value
}

func persistOutput(manager *Manager, store *RunStore, runID, stream string, source interface{ Read([]byte) (int, error) }) error {
	buffer := make([]byte, 32*1024)
	for {
		n, readErr := source.Read(buffer)
		if n > 0 {
			sequence, err := store.AppendOutput(context.Background(), runID, stream, buffer[:n])
			if err != nil {
				return err
			}
			_ = manager.writeEnvelope(context.Background(), "execution:output", workerprotocol.WorkerExecutionOutput{
				RunID: runID, Sequence: sequence, Stream: workerprotocol.Stream(stream), Data: string(buffer[:n]),
			})
		}
		if readErr != nil {
			if readErr == io.EOF {
				return nil
			}
			return readErr
		}
	}
}

