//go:build windows

// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"os/exec"
	"strconv"
	"time"
)

func configureProcess(command *exec.Cmd) {}

// taskkill /T terminates descendants as well as the shell process. Fall back
// to Process.Kill if taskkill is unavailable or fails.
func killProcessTree(command *exec.Cmd) {
	if command == nil || command.Process == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pid := strconv.Itoa(command.Process.Pid)
	if err := exec.CommandContext(ctx, "taskkill", "/PID", pid, "/T", "/F").Run(); err != nil {
		_ = command.Process.Kill()
	}
}
