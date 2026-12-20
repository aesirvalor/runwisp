// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

export interface WorkerOverviewRun {
    workerId: string;
    workerName: string;
    controllerName: string;
    controllerId: string;
    workerOnline: boolean;
    runId: string;
    executionName: string;
    status: string;
    dispatchedAt: string;
    startedAt?: string | undefined;
    finishedAt?: string | undefined;
    exitCode?: number | undefined;
    error?: string | undefined;
}

export interface WorkerOverviewSchedule {
    workerId: string;
    workerName: string;
    controllerName: string;
    controllerId: string;
    executionId: string;
    executionName: string;
    nextRunAt: string;
}

export interface WorkerOverviewData {
    runs: WorkerOverviewRun[];
    schedules: WorkerOverviewSchedule[];
}
