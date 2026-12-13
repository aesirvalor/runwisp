// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import "time"

const (
	outputFlushInterval  = 500 * time.Millisecond
	outputFlushThreshold = 16 * 1024
)
