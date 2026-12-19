<!-- SPDX-FileCopyrightText: PoppyCake, s.r.o. -->
<!-- SPDX-License-Identifier: GPL-3.0-or-later -->

<script lang="ts">
    import { ArrowRight, RotateCcwClock } from "@lucide/svelte";
    import {
        arrival,
        leave,
        RUN_STATUS_CONFIG,
        instanceSuffix,
        Card,
        EmptyState,
        formatRelativeTime,
        formatTriggeredByLabel,
        Heading,
        humanizeStatus,
    } from "@runwisp/ui";
    import type { RunMotion } from "@runwisp/ui";
    import { displayStatus, type Run } from "@runwisp/common";
    import RunStatusBadge from "./RunStatusBadge.svelte";
    import { failureExitCode, formatRunDurationLabel } from "./overview-format.js";
    import type { WorkerOverviewRun } from "./worker-overview";

    let {
        recentActivity,
        workerRecent = [],
        onWorkerRunClick,
        now,
        onRunClick,
        onViewAllRuns,
        getInstanceCount,
        motion,
    }: {
        recentActivity: Run[];
        workerRecent?: WorkerOverviewRun[];
        onWorkerRunClick: (workerId: string, runId: string) => void;
        now: Date;
        onRunClick: (taskName: string, runId: string) => void;
        onViewAllRuns: () => void;
        getInstanceCount: (taskName: string) => number;
        // Runs that finished live moments ago drop in with the shared arrival
        // cue. Rows only ever leave this list live (deleted, or pushed off the
        // bottom), so they always sweep out.
        motion: RunMotion;
    } = $props();

    // Local and Worker completions share one four-row recent-activity window.
    // This keeps the panel fixed while showing the newest events across both.
    let combinedActivity = $derived(
        [
            ...recentActivity.map((run) => ({
                kind: "local" as const,
                at: new Date(run.startedAt ?? run.createdAt).getTime(),
                run,
            })),
            ...workerRecent.map((run) => ({
                kind: "worker" as const,
                at: new Date(run.finishedAt ?? run.dispatchedAt).getTime(),
                run,
            })),
        ]
            .sort((a, b) => b.at - a.at)
            .slice(0, 4),
    );
    let visibleActivity = $derived(
        combinedActivity.filter((item) => item.kind === "local").map((item) => item.run),
    );
    let visibleWorkerActivity = $derived(
        combinedActivity.filter((item) => item.kind === "worker").map((item) => item.run),
    );
</script>

<Card padding="lg" class="flex h-[30rem] flex-col">
    <div class="flex min-h-5 items-center justify-between gap-3">
        <Heading level={2} size="sm">Recent activity</Heading>
        <button
            class="inline-flex items-center gap-1 font-mono text-xs font-medium text-on-surface-muted hover:text-primary"
            onclick={onViewAllRuns}
        >
            All runs
            <ArrowRight size={12} />
        </button>
    </div>

    {#if visibleActivity.length === 0 && visibleWorkerActivity.length === 0}
        <div class="mt-4">
            <EmptyState
                title="No recent activity"
                description="Runs will appear here once tasks begin executing."
                icon={RotateCcwClock}
            />
        </div>
    {:else}
        <div
            class="-mx-2.5 mt-4 min-h-0 flex-1 [scrollbar-gutter:stable] space-y-1.5 overflow-y-auto"
        >
            {#each combinedActivity as item (item.kind === "local" ? item.run.id : item.run.workerId + item.run.runId)}
                {#if item.kind === "local"}
                    {@const run = item.run}
                    {@const status = displayStatus(run.status, run.endReason)}
                    {@const statusConfig = RUN_STATUS_CONFIG[status]}
                    {@const exitCode = failureExitCode(run)}
                    {@const StatusIcon = statusConfig.icon}
                    {@const suffix = instanceSuffix(
                        run.instanceIndex,
                        getInstanceCount(run.taskName),
                    )}
                    <button
                        data-run-id={run.id}
                        use:arrival={motion.arrived(run.id)}
                        out:leave={() => true}
                        class="group flex w-full items-start gap-3 rounded-[3px] p-2.5 text-left hover:bevel-neutral"
                        onclick={() => onRunClick(run.taskName, run.id)}
                    >
                        <div
                            class="flex h-8 w-8 shrink-0 items-center justify-center rounded-[3px] {statusConfig.badge}"
                        >
                            <StatusIcon
                                size={14}
                                class="{statusConfig.color} {status === 'running'
                                    ? 'animate-spin'
                                    : ''}"
                            />
                        </div>
                        <div class="min-w-0 flex-1">
                            <div class="flex items-center justify-between gap-2">
                                <div class="flex min-w-0 items-center gap-1.5">
                                    <span
                                        class="truncate font-mono text-sm font-medium text-on-surface"
                                    >
                                        {run.taskName}{#if suffix}<span
                                                class="text-on-surface-muted"
                                            >
                                                {suffix}
                                            </span>{/if}
                                    </span>
                                    <RunStatusBadge
                                        tone={statusConfig.badge}
                                        class="shrink-0 uppercase"
                                    >
                                        {humanizeStatus(status)}
                                    </RunStatusBadge>
                                </div>
                                <ArrowRight
                                    size={12}
                                    class="shrink-0 text-on-surface-faint group-hover:text-on-surface-muted"
                                />
                            </div>
                            <p class="mt-0.5 font-mono text-xs text-on-surface-muted tabular-nums">
                                {formatRelativeTime(run.startedAt ?? run.createdAt, now)} &middot;
                                {formatRunDurationLabel(run)} &middot; {formatTriggeredByLabel(
                                    run.triggeredBy,
                                )}
                                {#if exitCode !== undefined}<span class="text-danger-soft-text">
                                        · Exit {exitCode}
                                    </span>{/if}
                            </p>
                        </div>
                    </button>
                {:else}
                    {@const run = item.run}
                    <button
                        class="group flex w-full items-start gap-3 rounded-[3px] p-2.5 text-left hover:bevel-neutral"
                        onclick={() => onWorkerRunClick(run.workerId, run.runId)}
                    >
                        <div
                            class="flex h-8 w-8 shrink-0 items-center justify-center rounded-[3px] text-on-surface-muted bevel-neutral"
                        >
                            <RotateCcwClock size={14} />
                        </div>
                        <div class="min-w-0 flex-1">
                            <div class="flex items-center justify-between gap-2">
                                <div class="min-w-0 flex-1">
                                    <div class="flex items-center justify-between gap-2">
                                        <span
                                            class="truncate font-mono text-sm font-medium text-on-surface"
                                        >
                                            {run.workerName}
                                        </span>
                                        <RunStatusBadge
                                            tone={run.status === "succeeded" ? "success" : "danger"}
                                            class="shrink-0 uppercase"
                                        >
                                            {run.status.replaceAll("_", " ")}
                                        </RunStatusBadge>
                                    </div>
                                    <p class="truncate text-xs text-on-surface-muted">
                                        {run.executionName}
                                    </p>
                                </div>
                                <ArrowRight
                                    size={12}
                                    class="shrink-0 text-on-surface-faint group-hover:text-on-surface-muted"
                                />
                            </div>
                            <p class="mt-0.5 font-mono text-xs text-on-surface-muted tabular-nums">
                                {new Date(run.finishedAt ?? run.dispatchedAt).toLocaleString()}
                            </p>
                        </div>
                    </button>
                {/if}
            {/each}
        </div>
    {/if}
</Card>
