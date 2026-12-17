// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/runwisp/runwisp/apps/runwisp/internal/version"
	"github.com/runwisp/runwisp/apps/runwisp/internal/worker"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Printf("runwisp-worker %s\\n", version.Version)
		return
	}

	cfg, err := worker.LoadConfig(version.Version)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runwisp-worker: %v\n", err)
		os.Exit(1)
	}
	if cfg.Credential == "" || cfg.WorkerID == "" {
		fmt.Fprintln(os.Stderr, "runwisp-worker: RUNWISP_WORKER_ID and RUNWISP_WORKER_TOKEN are required")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := worker.Run(ctx, cfg, nil); err != nil {
		fmt.Fprintf(os.Stderr, "runwisp-worker: %v\n", err)
		os.Exit(1)
	}
}
