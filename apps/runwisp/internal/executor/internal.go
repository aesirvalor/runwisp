// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package executor

import (
	"context"
	"errors"

	"github.com/runwisp/runwisp/apps/runwisp/internal/model"
)

// InternalBackend runs handlers owned by the daemon process. These handlers
// are registered by trusted bootstrap code and are not deserialized from
// external execution definitions.
type InternalBackend struct {
	handler func(context.Context, string, *model.Task, *model.Run) error
}

func (b *InternalBackend) Start(ctx context.Context, task *model.Task, run *model.Run, def model.ExecutionDef) (*Process, error) {
	internal, ok := def.(*model.InternalExecution)
	if !ok {
		return nil, errors.New("invalid internal execution definition")
	}
	if b.handler == nil {
		return nil, errors.New("internal task handler is not configured")
	}
	if internal.Handler == "" {
		return nil, errors.New("internal execution handler name is empty")
	}
	if err := b.handler(ctx, internal.Handler, task, run); err != nil {
		return nil, err
	}
	return &Process{Wait: func() (int, error) { return 0, nil }}, nil
}
