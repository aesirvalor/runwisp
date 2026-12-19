
package worker

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

type logLevel int

const (
	levelDebug logLevel = iota
	levelInfo
	levelWarn
	levelError
)

type WorkerLogger struct {
	mu       sync.Mutex
	file     *os.File
	fallback io.Writer
	minLevel logLevel
}

func ParseLogLevel(value string) (logLevel, error) {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case "", "INFO":
		return levelInfo, nil
	case "DBG":
		return levelDebug, nil
	case "WARN":
		return levelWarn, nil
	case "ERR":
		return levelError, nil
	default:
		return levelInfo, fmt.Errorf("invalid worker log level %q; expected INFO, ERR, WARN, or DBG", value)
	}
}

func NewWorkerLogger(directory, level string) (*WorkerLogger, error) {
	minLevel, err := ParseLogLevel(level)
	if err != nil {
		return nil, err
	}

	logger := &WorkerLogger{
		fallback: os.Stderr,
		minLevel: minLevel,
	}

	if strings.TrimSpace(directory) == "" {
		directory = "./logs"
	}

	if err := os.MkdirAll(directory, 0700); err != nil {
		return logger, fmt.Errorf("create worker log directory: %w", err)
	}

	file, err := os.OpenFile(
		filepath.Join(directory, "worker.log"),
		os.O_CREATE|os.O_APPEND|os.O_WRONLY,
		0600,
	)
	if err != nil {
		return logger, fmt.Errorf("open worker diagnostic log: %w", err)
	}

	logger.file = file
	return logger, nil
}

func (l *WorkerLogger) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.file.Close()
}

func (l *WorkerLogger) Info(message string) {
	l.write(levelInfo, "INFO", message, "", 3)
}

func (l *WorkerLogger) Debug(message string) {
	l.write(levelDebug, "DBG", message, "", 3)
}

func (l *WorkerLogger) Warn(message string) {
	l.write(levelWarn, "WARN", message, "", 3)
}

func (l *WorkerLogger) Error(err error) {
	if err == nil {
		return
	}
	l.write(levelError, "ERR", err.Error(), captureStack(2), 3)
}

func (l *WorkerLogger) Errorf(format string, args ...any) {
	l.write(levelError, "ERR", fmt.Sprintf(format, args...), captureStack(2), 3)
}

func (l *WorkerLogger) Panic(value any) {
	l.write(levelError, "ERR", fmt.Sprintf("panic: %v", value), string(debug.Stack()), 3)
}

func (l *WorkerLogger) write(level logLevel, label, message, stack string, callerSkip int) {
	if l == nil || level < l.minLevel {
		return
	}

	_, file, line, ok := runtime.Caller(callerSkip)
	if !ok {
		file = "unknown"
		line = 0
	}
	file = filepath.ToSlash(file)

	timestamp := time.Now().Format("20060102 15:04:05")
	entry := fmt.Sprintf("%s|%s|%s:%d |=> %s\n", timestamp, label, file, line, message)

	if stack != "" {
		for _, line := range strings.Split(strings.TrimRight(stack, "\n"), "\n") {
			entry += "    " + line + "\n"
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	var writer io.Writer = l.file
	if writer == nil {
		writer = l.fallback
	}
	if writer != nil {
		_, _ = io.WriteString(writer, entry)
	}
}

func captureStack(skip int) string {
	var pcs [64]uintptr
	n := runtime.Callers(skip+1, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])

	var result strings.Builder
	for {
		frame, more := frames.Next()
		fmt.Fprintf(&result, "%s\n    %s:%d\n", frame.Function, frame.File, frame.Line)
		if !more {
			break
		}
	}
	return result.String()
}
