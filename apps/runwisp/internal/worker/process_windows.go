//go:build windows

// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import "os/exec"

// Windows currently terminates the launched shell process. A future Windows
// Job Object implementation can provide the same descendant-process guarantee
// as Unix process groups.
func configureProcess(command *exec.Cmd) {}

func killProcessTree(command *exec.Cmd) {
	if command != nil && command.Process != nil {
		_ = command.Process.Kill()
	}
}
