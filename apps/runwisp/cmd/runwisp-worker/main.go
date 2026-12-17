// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/runwisp/runwisp/apps/runwisp/internal/version"
	"github.com/runwisp/runwisp/apps/runwisp/internal/worker"
)

func main() {
	flags := flag.NewFlagSet("runwisp-worker", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	help := flags.Bool("help", false, "show this help message")
	flags.BoolVar(help, "h", false, "show this help message")
	showVersion := flags.Bool("version", false, "show version")

	flags.Usage = func() {
		fmt.Fprintln(os.Stderr, "Usage: runwisp-worker [options]")
		fmt.Fprintln(os.Stderr, "\nRuns a RunWisp remote worker. Configuration is supplied through environment variables:")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_ID                 Registered Worker ID")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_TOKEN              Worker credential")
		fmt.Fprintln(os.Stderr, "  RUNWISP_CONTROLLER_URL            Controller base URL (https://...)")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_CONCURRENCY        Maximum scheduled concurrent executions (default: 1)")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_STATE_PATH         SQLite state database path")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_ALLOW_INSECURE     Allow http:// Controller URLs (default: false)")
		fmt.Fprintln(os.Stderr, "\nOptions:")
		flags.PrintDefaults()
	}

	if err := flags.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}
	if *help {
		flags.Usage()
		return
	}
	if *showVersion {
		fmt.Printf("runwisp-worker %s\n", version.Version)
		return
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "runwisp-worker: unexpected argument %q\n", flags.Arg(0))
		flags.Usage()
		os.Exit(2)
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
