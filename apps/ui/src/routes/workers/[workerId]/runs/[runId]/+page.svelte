<!-- SPDX-FileCopyrightText: PoppyCake, s.r.o. -->
<!-- SPDX-License-Identifier: GPL-3.0-or-later -->

<script lang="ts">
    import { resolve } from "$app/paths";
    import { page } from "$app/stores";
    import { ArrowLeft, RefreshCw } from "@lucide/svelte";
    import AsyncDataView from "$lib/components/AsyncDataView.svelte";
    import { workersApi } from "$lib/api";
    import { AsyncData } from "$lib/utils/async-data.svelte";

    const workerId = $derived($page.params.workerId);
    const runId = $derived($page.params.runId);
    const runData = new AsyncData(async () => {
        if (!workerId || !runId) {
            throw new Error("Worker ID or run ID is missing from the route.");
        }
        const [run, output] = await Promise.all([
            workersApi.getRun(workerId, runId),
            workersApi.getRunOutput(workerId, runId),
        ]);
        return { run, output: output.items ?? [] };
    });

    $effect(() => {
        if (workerId && runId) void runData.fetch();
    });

    function formatDate(value: string | undefined): string {
        if (!value) return "—";
        const date = new Date(value);
        return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString();
    }

    function formatDuration(startedAt: string | undefined, finishedAt: string | undefined): string {
        if (!startedAt || !finishedAt) return "—";
        const duration = new Date(finishedAt).getTime() - new Date(startedAt).getTime();
        if (!Number.isFinite(duration) || duration < 0) return "—";
        const seconds = Math.floor(duration / 1000);
        if (seconds < 60) return `${seconds}s`;
        const minutes = Math.floor(seconds / 60);
        if (minutes < 60) return `${minutes}m ${seconds % 60}s`;
        return `${Math.floor(minutes / 60)}h ${minutes % 60}m`;
    }
</script>

<div class="mx-auto max-w-5xl space-y-4">
    <a
        href={resolve("/workers/[workerId]", { workerId: runData.data?.run.workerId ?? "" })}
        class="inline-flex items-center gap-2 text-sm text-on-surface-muted transition-colors hover:text-on-surface"
    >
        <ArrowLeft size={16} />
        Back to worker
    </a>

    <AsyncDataView data={runData}>
        {#if runData.data}
            {@const run = runData.data.run}
            {@const output = runData.data.output}
            <div class="flex flex-wrap items-start justify-between gap-3">
                <div>
                    <h1 class="text-xl font-semibold text-on-surface">{run.executionName}</h1>
                    <p class="mt-1 font-mono text-xs break-all text-on-surface-muted">
                        {run.runId}
                    </p>
                </div>
                <div class="flex items-center gap-3">
                    <span
                        class="rounded-[3px] bg-surface-sunken px-2 py-1 font-mono text-xs text-on-surface"
                    >
                        {run.status}
                    </span>
                    <button
                        type="button"
                        onclick={() => void runData.fetch()}
                        class="inline-flex items-center gap-2 rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface transition-colors hover:bg-surface-sunken"
                    >
                        <RefreshCw size={16} />
                        Refresh
                    </button>
                </div>
            </div>

            <section class="rounded-[3px] border border-outline bg-surface-raised p-4 shadow-card">
                <h2 class="font-semibold text-on-surface">Run details</h2>
                <div class="mt-4 grid gap-4 text-sm sm:grid-cols-2 lg:grid-cols-3">
                    <div>
                        <p class="text-xs text-on-surface-faint">Worker</p>
                        <p class="mt-1 font-mono text-on-surface">{run.workerId}</p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Execution ID</p>
                        <p class="mt-1 font-mono text-on-surface">{run.executionId}</p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Dispatched</p>
                        <p class="mt-1 text-on-surface">{formatDate(run.dispatchedAt)}</p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Accepted</p>
                        <p class="mt-1 text-on-surface">{formatDate(run.acceptedAt)}</p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Started</p>
                        <p class="mt-1 text-on-surface">{formatDate(run.startedAt)}</p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Finished</p>
                        <p class="mt-1 text-on-surface">{formatDate(run.finishedAt)}</p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Duration</p>
                        <p class="mt-1 font-mono text-on-surface">
                            {formatDuration(run.startedAt, run.finishedAt)}
                        </p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Exit code</p>
                        <p class="mt-1 font-mono text-on-surface">{run.exitCode ?? "—"}</p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Last heartbeat</p>
                        <p class="mt-1 text-on-surface">{formatDate(run.lastHeartbeatAt)}</p>
                    </div>
                </div>
                {#if run.error || run.rejectionCode}
                    <div class="mt-4 border-t border-outline pt-3 text-sm text-danger">
                        {#if run.error}<p>{run.error}</p>{/if}
                        {#if run.rejectionCode}<p>Rejection code: {run.rejectionCode}</p>{/if}
                    </div>
                {/if}
            </section>

            <section class="space-y-3">
                <div class="flex items-center justify-between gap-3">
                    <div>
                        <h2 class="font-semibold text-on-surface">Execution output</h2>
                        <p class="mt-1 text-sm text-on-surface-muted">
                            Ordered stdout and stderr chunks
                        </p>
                    </div>
                    <span
                        class="rounded-[3px] bg-surface-sunken px-2 py-1 font-mono text-xs text-on-surface-muted"
                    >
                        {output.length} chunks
                    </span>
                </div>
                {#if output.length === 0}
                    <div
                        class="rounded-[3px] border border-dashed border-outline bg-surface-raised p-4 text-sm text-on-surface-muted"
                    >
                        No output has been recorded for this run.
                    </div>
                {:else}
                    <div
                        class="overflow-hidden rounded-[3px] border border-outline bg-surface-raised"
                    >
                        {#each output as chunk (chunk.sequence)}
                            <div class="border-b border-outline last:border-b-0">
                                <div
                                    class="flex items-center justify-between bg-surface-sunken px-3 py-2 text-xs"
                                >
                                    <span class="font-mono text-on-surface">{chunk.stream}</span>
                                    <span class="font-mono text-on-surface-muted">
                                        #{chunk.sequence}
                                    </span>
                                </div>
                                <pre
                                    class="overflow-x-auto p-3 font-mono text-xs leading-relaxed break-words whitespace-pre-wrap text-on-surface">{chunk.data}</pre>
                            </div>
                        {/each}
                    </div>
                    {#if output.length === 512}
                        <p class="text-xs text-on-surface-faint">
                            Showing the first 512 output chunks. Additional output pagination can be
                            added next.
                        </p>
                    {/if}
                {/if}
            </section>
        {/if}
    </AsyncDataView>
</div>
