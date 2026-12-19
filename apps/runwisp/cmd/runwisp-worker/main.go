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
	configPath := flags.String("config", worker.DefaultConfigPath, "path to Worker YAML configuration")

	flags.Usage = func() {
		fmt.Fprintln(os.Stderr, "Usage: runwisp-worker [options]")
		fmt.Fprintln(os.Stderr, "\nRuns a RunWisp remote Worker. On first start it creates worker.yaml; edit the file and start again.")
		fmt.Fprintln(os.Stderr, "\nOptions:")
		flags.PrintDefaults()
		fmt.Fprintln(os.Stderr, "\nEnvironment variables may override YAML values:")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_ID")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_TOKEN")
		fmt.Fprintln(os.Stderr, "  RUNWISP_CONTROLLER_URL")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_CONCURRENCY")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_STATE_PATH")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_ALLOW_INSECURE")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_LOG_DIRECTORY")
		fmt.Fprintln(os.Stderr, "  RUNWISP_WORKER_LOG_LEVEL")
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

	cfg, err := worker.LoadConfig(version.Version, *configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runwisp-worker: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := worker.Run(ctx, cfg, nil); err != nil {
		fmt.Fprintf(os.Stderr, "runwisp-worker: %v\n", err)
		os.Exit(1)
	}
}
