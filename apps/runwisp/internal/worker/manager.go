// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
	"github.com/runwisp/runwisp/apps/runwisp/internal/worker/shellvalidator"
)

// Manager owns process state for one Worker process. It outlives individual
// WebSocket sessions, so a reconnect never restarts an execution.
type Manager struct {
	store       *RunStore
	bootID      string
	concurrency int
	ctx         context.Context
	cancel      context.CancelFunc

	mu          sync.Mutex
	active      map[string]context.CancelFunc
	session     *Connection
	wg          sync.WaitGroup
	outputLocks sync.Map // run ID -> *outputState; preserves stdout/stderr sequence order
	logger      *WorkerLogger
}

func NewManager(parent context.Context, store *RunStore, bootID string, concurrency int, loggers ...*WorkerLogger) (*Manager, error) {
	if parent == nil || store == nil || bootID == "" || concurrency < 1 {
		return nil, fmt.Errorf("manager requires a context, run store, boot ID, and positive concurrency")
	}
	ctx, cancel := context.WithCancel(parent)
	var logger *WorkerLogger
	if len(loggers) > 0 {
		logger = loggers[0]
	}
	return &Manager{
		store: store, bootID: bootID, concurrency: concurrency,
		ctx: ctx, cancel: cancel, active: make(map[string]context.CancelFunc), logger: logger,
	}, nil
}

// Close cancels all active executions and waits for their process trees and
// output readers to finish before the Worker closes its durable store.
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

func (m *Manager) sendEnvelope(messageType string, payload any) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = m.writeEnvelope(ctx, messageType, payload)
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
		m.logger.Error(fmt.Errorf("read durable execution inventory; using active in-memory runs: %w", err))
		m.mu.Lock()
		refs := make([]workerprotocol.WorkerExecutionRef, 0, len(m.active))
		for runID := range m.active {
			refs = append(refs, workerprotocol.WorkerExecutionRef{
				ExecutionID: runID, Status: string(RunStatusRunning),
			})
		}
		m.mu.Unlock()
		return refs, nil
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
		m.logger.Error(fmt.Errorf("read worker execution inventory: %w", err))
		return []workerprotocol.WorkerExecutionRef{}
	}
	return refs
}

// ReplayPendingOutput resends durable output after a new Controller session
// is established. Sequence numbers let the Controller deduplicate chunks
// that may have been sent before the previous connection dropped.
func (m *Manager) ReplayPendingOutput(ctx context.Context, conn *Connection) error {
	runIDs, err := m.store.ListRunsWithPendingOutput(ctx)
	if err != nil {
		m.logger.Error(fmt.Errorf("list pending worker output; continuing session without replay: %w", err))
		return nil
	}
	for _, runID := range runIDs {
		chunks, err := m.store.ListPendingOutput(ctx, runID, 256)
		if err != nil {
			m.logger.Error(fmt.Errorf("list pending output for run %q; continuing session without replay: %w", runID, err))
			continue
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

// ReplayCompleted resends terminal events until the Controller acknowledges
// their durable persistence. The Worker-local SQLite outbox survives restarts.
func (m *Manager) ReplayCompleted(ctx context.Context, conn *Connection) error {
	records, err := m.store.ListPendingCompletions(ctx)
	if err != nil {
		m.logger.Error(fmt.Errorf("list pending worker completions; continuing session without replay: %w", err))
		return nil
	}
	for _, record := range records {
		if err := replayRunState(ctx, conn, &record); err != nil {
			return err
		}
	}
	return nil
}

// AcknowledgeOutput separates durable output acknowledgements from volatile
// sequence numbers emitted after SQLite entered degraded mode.
func (m *Manager) AcknowledgeOutput(ctx context.Context, runID string, sequence int64) error {
	if value, ok := m.outputLocks.Load(runID); ok {
		state := value.(*outputState)
		state.mu.Lock()
		degraded := state.degraded
		lastSequence := state.lastSequence
		state.mu.Unlock()
		if degraded && sequence <= lastSequence {
			// SQLite is degraded, so acknowledgement cannot safely update the
			// local outbox. Keep the session alive; durable rows remain replayable
			// if the store becomes available again.
			return nil
		}
	}
	return m.store.AcknowledgeOutput(ctx, runID, sequence)
}

func (m *Manager) Cancel(runID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	cancel, ok := m.active[runID]
	if ok {
		cancel()
	}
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
	origin := dispatch.Origin
	if origin == "" {
		// Backward compatibility: dispatches from older Controllers are scheduled.
		origin = workerprotocol.DispatchOriginScheduled
	}
	if origin != workerprotocol.DispatchOriginScheduled && origin != workerprotocol.DispatchOriginManual {
		return conn.rejectDispatch(ctx, dispatch.RunID, dispatch.TaskID, "invalid_dispatch_origin", "dispatch origin must be scheduled or manual")
	}
	if origin == workerprotocol.DispatchOriginScheduled && len(m.active) >= m.concurrency {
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
		// Lifecycle frames may have been lost before the previous connection
		// dropped. Replay them before completion so the Controller can safely
		// apply a terminal result even when its last durable state was dispatched.
		if err := conn.writeEnvelope(ctx, "execution:accepted", workerprotocol.WorkerExecutionAccepted{
			RunID: record.RunID, TaskID: record.TaskID, AcceptedAtMs: record.AcceptedAt.UnixMilli(),
		}); err != nil {
			return err
		}
		if record.StartedAt != nil {
			if err := conn.writeEnvelope(ctx, "execution:started", workerprotocol.WorkerExecutionStarted{
				RunID: record.RunID, TaskID: record.TaskID, StartedAtMs: record.StartedAt.UnixMilli(),
			}); err != nil {
				return err
			}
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
	if err := shellvalidator.Validate(dispatch.Script); err != nil {
		m.logger.Error(fmt.Errorf("shell validation failed for run %q: %w", dispatch.RunID, err))
		// Keep the Controller-facing message intentionally generic. The
		// detailed validation reason is recorded only in the Worker log.
		m.finishRun(dispatch, RunStatusFailed, "reported!", nil)
		return
	}

	command := exec.Command("bash", "-c", dispatch.Script)
	command.Dir = dispatch.WorkingDirectory
	configureProcess(command)

	stdoutReader, stdoutWriter, err := os.Pipe()
	if err != nil {
		m.finishWithoutStart(dispatch, fmt.Errorf("create stdout pipe: %w", err))
		return
	}
	stderrReader, stderrWriter, err := os.Pipe()
	if err != nil {
		_ = stdoutReader.Close()
		_ = stdoutWriter.Close()
		m.finishWithoutStart(dispatch, fmt.Errorf("create stderr pipe: %w", err))
		return
	}
	command.Stdout = stdoutWriter
	command.Stderr = stderrWriter
	if err := command.Start(); err != nil {
		_ = stdoutReader.Close()
		_ = stdoutWriter.Close()
		_ = stderrReader.Close()
		_ = stderrWriter.Close()
		m.finishWithoutStart(dispatch, fmt.Errorf("start bash: %w", err))
		return
	}
	startedWall := time.Now()
	m.logger.Info(fmt.Sprintf("execution started runId=%s execution=%s", dispatch.RunID, dispatch.TaskName))
	// The child owns its copies now. Closing the parent write ends lets the
	// readers observe EOF after the process group exits.
	_ = stdoutWriter.Close()
	_ = stderrWriter.Close()
	defer stdoutReader.Close()
	defer stderrReader.Close()
	defer func() {
		if value, ok := m.outputLocks.Load(dispatch.RunID); ok {
			state := value.(*outputState)
			state.mu.Lock()
			degraded := state.degraded
			state.mu.Unlock()
			if !degraded {
				m.outputLocks.Delete(dispatch.RunID)
			}
		}
	}()

	outputErrors := make(chan error, 2)
	var readers sync.WaitGroup
	readers.Add(2)
	go func() {
		defer readers.Done()
		outputErrors <- persistOutput(m, m.store, dispatch.RunID, "stdout", stdoutReader)
	}()
	go func() {
		defer readers.Done()
		outputErrors <- persistOutput(m, m.store, dispatch.RunID, "stderr", stderrReader)
	}()

	startedAt := time.Now()
	if err := m.store.MarkRunStarted(context.Background(), dispatch.RunID, startedAt); err != nil {
		m.logger.Error(fmt.Errorf("persist execution start for run %q; continuing without durable state: %w", dispatch.RunID, err))
	}
	m.sendEnvelope("execution:started", workerprotocol.WorkerExecutionStarted{
		RunID: dispatch.RunID, TaskID: dispatch.TaskID, StartedAtMs: startedAt.UnixMilli(),
	})
	// Send an initial supervisor heartbeat immediately; short executions
	// should not finish before their first heartbeat interval elapses.
	m.sendEnvelope("execution:heartbeat", workerprotocol.WorkerExecutionHeartbeat{
		RunID: dispatch.RunID, SentAtMs: time.Now().UnixMilli(),
	})

	var taskTimeout time.Duration
	if dispatch.TimeoutMs > 0 {
		taskTimeout = time.Duration(dispatch.TimeoutMs) * time.Millisecond
	}
	deadline, err := calculateExecutionDeadline(startedAt, taskTimeout, time.Local)
	if err != nil {
		killProcessTree(command)
		_ = command.Wait()
		readers.Wait()
		m.finishRunningRun(dispatch, RunStatusFailed, err.Error(), nil)
		return
	}
	timer := time.NewTimer(time.Until(deadline.at))
	defer timer.Stop()

	heartbeatInterval := 15 * time.Second
	if dispatch.HeartbeatIntervalMs > 0 {
		heartbeatInterval = time.Duration(dispatch.HeartbeatIntervalMs) * time.Millisecond
	}
	heartbeatTicker := time.NewTicker(heartbeatInterval)
	defer heartbeatTicker.Stop()

	waitDone := make(chan error, 1)
	go func() { waitDone <- command.Wait() }()

	var waitErr error
	status := RunStatusFailed
	message := ""
	finished := false
	readersDone := 0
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
			// Bash may exit while a background descendant still holds a pipe.
			// End the process group before waiting for both output readers.
			killProcessTree(command)
			finished = true
		case <-heartbeatTicker.C:
			// The supervisor heartbeat is independent of child output. It
			// reports supervisor progress even while the script is silent.
			m.sendEnvelope("execution:heartbeat", workerprotocol.WorkerExecutionHeartbeat{
				RunID: dispatch.RunID, SentAtMs: time.Now().UnixMilli(),
			})
		case <-timer.C:
			status = RunStatusTimedOut
			message = string(deadline.reason)
			killProcessTree(command)
			waitErr = <-waitDone
			finished = true
		case <-ctx.Done():
			if m.ctx.Err() != nil {
				status = RunStatusInterrupted
				message = "worker process is shutting down"
			} else {
				status = RunStatusCancelled
				message = "execution was cancelled by the controller"
			}
			killProcessTree(command)
			waitErr = <-waitDone
			finished = true
		case readErr := <-outputErrors:
			readersDone++
			if readErr != nil {
				m.logger.Error(fmt.Errorf("read execution output for run %q: %w", dispatch.RunID, readErr))
			}
		}
	}

	readers.Wait()
	for i := readersDone; i < 2; i++ {
		if readErr := <-outputErrors; readErr != nil {
			m.logger.Error(fmt.Errorf("read execution output for run %q: %w", dispatch.RunID, readErr))
		}
	}
	m.finishRunningRun(dispatch, status, message, waitErr)
	m.logger.Info(fmt.Sprintf("execution ended runId=%s status=%s duration=%s", dispatch.RunID, status, time.Since(startedWall).Round(time.Millisecond)))
}

func (m *Manager) finishWithoutStart(dispatch workerprotocol.WorkerExecutionDispatch, cause error) {
	m.finishRun(dispatch, RunStatusFailed, cause.Error(), nil)
}

func (m *Manager) finishRunningRun(dispatch workerprotocol.WorkerExecutionDispatch, status RunStatus, message string, waitErr error) {
	var exitCode *int
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			code := exitErr.ExitCode()
			exitCode = &code
		}
	}
	m.finishRun(dispatch, status, message, exitCode)
}

func (m *Manager) finishRun(dispatch workerprotocol.WorkerExecutionDispatch, status RunStatus, message string, exitCode *int) {
	if status != RunStatusSucceeded && message != "" {
		m.logger.Error(fmt.Errorf("execution run %q ended with status %s: %s", dispatch.RunID, status, message))
	}
	finishedAt := time.Now().UTC()
	lastSequence := int64(-1)
	if value, ok := m.outputLocks.Load(dispatch.RunID); ok {
		state := value.(*outputState)
		state.mu.Lock()
		lastSequence = state.lastSequence
		state.mu.Unlock()
	}
	if record, err := m.store.GetRun(context.Background(), dispatch.RunID); err == nil {
		if lastSequence < record.LastOutputSequence {
			lastSequence = record.LastOutputSequence
		}
		if err := m.store.MarkRunCompleted(context.Background(), dispatch.RunID, status, finishedAt, exitCode, message, lastSequence); err != nil {
			m.logger.Error(fmt.Errorf("persist completion for worker run %q; reporting volatile completion: %w", dispatch.RunID, err))
		}
	} else {
		m.logger.Error(fmt.Errorf("read worker run %q before completion; reporting volatile completion: %w", dispatch.RunID, err))
	}
	result := workerprotocol.WorkerExecutionCompleted{
		RunID: dispatch.RunID, TaskID: dispatch.TaskID, FinishedAtMs: finishedAt.UnixMilli(),
		Status: workerprotocol.Status(status), ExitCode: valueOrZero(exitCode),
		LastOutputSequence: lastSequence, Error: message,
	}
	sendCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// The terminal row is the durable outbox. Keep replaying it until the
	// Controller confirms that its own SQLite commit has completed.
	if err := m.writeEnvelope(sendCtx, "execution:completed", result); err != nil {
		m.logger.Error(fmt.Errorf("send completion for worker run %q: %w", dispatch.RunID, err))
	}
}

func valueOrZero(value *int) int {
	if value == nil {
		return 0
	}
	return *value
}

type outputState struct {
	mu              sync.Mutex
	lastSequence    int64
	durableSequence int64
	degraded        bool
}

func persistOutput(manager *Manager, store *RunStore, runID, stream string, source io.Reader) error {
	type readResult struct {
		data []byte
		err  error
	}

	results := make(chan readResult, 1)
	done := make(chan struct{})
	defer close(done)

	// Keep pipe reads independent from the flush timer so a quiet stream can
	// still flush buffered bytes while its reader is blocked waiting for data.
	go func() {
		buffer := make([]byte, 32*1024)
		for {
			n, err := source.Read(buffer)
			result := readResult{err: err}
			if n > 0 {
				result.data = append([]byte(nil), buffer[:n]...)
			}
			select {
			case results <- result:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()

	record, recordErr := store.GetRun(context.Background(), runID)
	initialSequence := int64(-1)
	if recordErr == nil {
		initialSequence = record.LastOutputSequence
	} else {
		manager.logger.Error(fmt.Errorf("initialize output sequence for run %q: %w", runID, recordErr))
	}
	lockValue, _ := manager.outputLocks.LoadOrStore(runID, &outputState{lastSequence: initialSequence, durableSequence: initialSequence})
	state := lockValue.(*outputState)
	pending := make([]byte, 0, outputFlushThreshold)
	var timer *time.Timer
	var timerC <-chan time.Time

	stopTimer := func() {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerC = nil
	}

	flush := func() error {
		if len(pending) == 0 {
			stopTimer()
			return nil
		}

		state.mu.Lock()
		sequence := state.lastSequence + 1
		var err error
		if !state.degraded {
			sequence, err = store.AppendOutput(context.Background(), runID, stream, pending)
			if err == nil {
				state.durableSequence = sequence
			}
			if err != nil {
				state.degraded = true
				manager.logger.Error(fmt.Errorf("persist output for run %q; switching to live-only output: %w", runID, err))
				sequence = state.lastSequence + 1
			}
		}
		state.lastSequence = sequence
		state.mu.Unlock()
		manager.sendEnvelope("execution:output", workerprotocol.WorkerExecutionOutput{
			RunID: runID, Sequence: sequence, Stream: workerprotocol.Stream(stream), Data: string(pending),
		})

		pending = pending[:0]
		stopTimer()
		return nil
	}

	for {
		select {
		case result := <-results:
			if len(result.data) > 0 {
				if len(pending) == 0 {
					timer = time.NewTimer(outputFlushInterval)
					timerC = timer.C
				}
				pending = append(pending, result.data...)
				if len(pending) >= outputFlushThreshold {
					if err := flush(); err != nil {
						return err
					}
				}
			}
			if result.err != nil {
				if err := flush(); err != nil {
					return err
				}
				if errors.Is(result.err, io.EOF) {
					return nil
				}
				return result.err
			}
		case <-timerC:
			timerC = nil
			if err := flush(); err != nil {
				return err
			}
		}
	}
}
