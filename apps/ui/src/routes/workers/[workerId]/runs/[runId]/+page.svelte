<!-- SPDX-FileCopyrightText: PoppyCake, s.r.o. -->
<!-- SPDX-License-Identifier: GPL-3.0-or-later -->

<script lang="ts">
    import { onMount, tick } from "svelte";
    import { resolve } from "$app/paths";
    import { page } from "$app/stores";
    import { ArrowLeft, RefreshCw } from "@lucide/svelte";
    import AsyncDataView from "$lib/components/AsyncDataView.svelte";
    import { workersApi } from "$lib/api";
    import { appEventStream } from "$lib/stores/app-stream";
    import { AsyncData } from "$lib/utils/async-data.svelte";

    const workerId = $derived($page.params.workerId);
    const runId = $derived($page.params.runId);
    const OUTPUT_PAGE_SIZE = 512;
    const INITIAL_OUTPUT_LINES = 100;
    type OutputChunk = { sequence: number; stream: string; data: string };
    type LogEntry =
        | { id: string; kind: "output"; chunk: OutputChunk }
        | { id: string; kind: "heartbeat"; sentAt: string };
    const terminalStatuses = new Set([
        "succeeded",
        "failed",
        "cancelled",
        "timed_out",
        "interrupted",
        "rejected",
    ]);

    const runData = new AsyncData(async () => {
        if (!workerId || !runId) {
            throw new Error("Worker ID or run ID is missing from the route.");
        }
        return workersApi.getRun(workerId, runId);
    });
    let output = $state<OutputChunk[]>([]);
    let logEntries = $state<LogEntry[]>([]);
    let outputContainer = $state<HTMLDivElement>();
    let loadingOutput = $state(false);
    let outputError = $state<string | null>(null);
    let outputRefreshPending = false;

    function isTerminal(): boolean {
        return terminalStatuses.has(runData.data?.status ?? "");
    }

    function countLines(chunks: OutputChunk[]): number {
        return chunks.reduce((total, chunk) => total + (chunk.data.match(/\\n/g)?.length ?? 0), 0);
    }

    async function appendOutput(items: OutputChunk[]) {
        if (items.length === 0) return;
        const wasAtBottom = outputContainer
            ? outputContainer.scrollHeight -
                  outputContainer.scrollTop -
                  outputContainer.clientHeight <
              40
            : true;
        const known = new Set(output.map((chunk) => chunk.sequence));
        const fresh = items.filter((chunk) => !known.has(chunk.sequence));
        if (fresh.length === 0) return;
        output = [...output, ...fresh].sort((a, b) => a.sequence - b.sequence);
        logEntries = [
            ...logEntries,
            ...fresh.map((chunk) => ({
                id: `output-${chunk.sequence}`,
                kind: "output" as const,
                chunk,
            })),
        ];
        await tick();
        if (wasAtBottom && outputContainer)
            outputContainer.scrollTop = outputContainer.scrollHeight;
    }

    async function loadOutput(reset = false, initial = false) {
        if (!workerId || !runId || loadingOutput) return;
        loadingOutput = true;
        outputError = null;
        try {
            if (reset) {
                output = [];
                logEntries = logEntries.filter((entry) => entry.kind === "heartbeat");
            }
            let afterSequence = output.at(-1)?.sequence ?? -1;
            let keepLoading = true;
            while (keepLoading) {
                const response = await workersApi.getRunOutput(
                    workerId,
                    runId,
                    afterSequence,
                    OUTPUT_PAGE_SIZE,
                );
                const items = (response.items ?? []) as OutputChunk[];
                await appendOutput(items);
                const lastItem = items.at(-1);
                if (lastItem) afterSequence = lastItem.sequence;
                const enoughLines = initial && countLines(output) >= INITIAL_OUTPUT_LINES;
                keepLoading = items.length === OUTPUT_PAGE_SIZE && !enoughLines;
                if (!initial) keepLoading = false;
            }
        } catch (error) {
            outputError =
                error instanceof Error ? error.message : "Failed to load execution output.";
        } finally {
            loadingOutput = false;
        }
    }

    async function fetchNewOutput() {
        if (!workerId || !runId || isTerminal()) return;
        if (loadingOutput) {
            outputRefreshPending = true;
            return;
        }
        loadingOutput = true;
        try {
            const response = await workersApi.getRunOutput(
                workerId,
                runId,
                output.at(-1)?.sequence ?? -1,
                OUTPUT_PAGE_SIZE,
            );
            await appendOutput((response.items ?? []) as OutputChunk[]);
        } catch (error) {
            outputError =
                error instanceof Error ? error.message : "Failed to update execution output.";
        } finally {
            loadingOutput = false;
            if (outputRefreshPending) {
                outputRefreshPending = false;
                void fetchNewOutput();
            }
        }
    }

    function refreshRun() {
        void runData.fetch();
        void loadOutput(true, true);
    }

    onMount(() => {
        let active = true;
        const unsubscribeOutput = appEventStream.subscribe("worker.execution.output", (data) => {
            if (!active || isTerminal()) return;
            try {
                const event = JSON.parse(data) as { workerId?: string; runId?: string };
                if (event.workerId === workerId && event.runId === runId) void fetchNewOutput();
            } catch {
                // Ignore malformed or unrelated SSE payloads.
            }
        });
        const unsubscribeStatus = appEventStream.subscribe("worker.execution.updated", (data) => {
            if (!active) return;
            try {
                const event = JSON.parse(data) as { workerId?: string; runId?: string };
                if (event.workerId === workerId && event.runId === runId) void runData.fetch();
            } catch {
                // Ignore malformed or unrelated SSE payloads.
            }
        });
        const unsubscribeHeartbeat = appEventStream.subscribe(
            "worker.execution.heartbeat",
            (data) => {
                if (!active || isTerminal()) return;
                try {
                    const event = JSON.parse(data) as {
                        workerId?: string;
                        runId?: string;
                        sentAt?: string;
                    };
                    if (event.workerId !== workerId || event.runId !== runId || !event.sentAt)
                        return;
                    const id = `heartbeat-${event.sentAt}`;
                    if (logEntries.some((entry) => entry.id === id)) return;
                    const wasAtBottom = outputContainer
                        ? outputContainer.scrollHeight -
                              outputContainer.scrollTop -
                              outputContainer.clientHeight <
                          40
                        : true;
                    logEntries = [...logEntries, { id, kind: "heartbeat", sentAt: event.sentAt }];
                    void tick().then(() => {
                        if (wasAtBottom && outputContainer)
                            outputContainer.scrollTop = outputContainer.scrollHeight;
                    });
                } catch {
                    // Ignore malformed or unrelated SSE payloads.
                }
            },
        );
        void (async () => {
            await runData.fetch();
            if (!active) return;
            const latestHeartbeat = runData.data?.lastHeartbeatAt;
            if (latestHeartbeat) {
                logEntries = [
                    {
                        id: `heartbeat-${latestHeartbeat}`,
                        kind: "heartbeat",
                        sentAt: latestHeartbeat,
                    },
                ];
            }
            await loadOutput(true, true);
        })();
        return () => {
            active = false;
            unsubscribeOutput();
            unsubscribeHeartbeat();
            unsubscribeStatus();
        };
    });

    function formatStatus(status: string): string {
        return status
            .split("_")
            .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
            .join(" ");
    }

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
        href={resolve("/workers/[workerId]", { workerId: runData.data?.workerId ?? "" })}
        class="inline-flex items-center gap-2 text-sm text-on-surface-muted transition-colors hover:text-on-surface"
    >
        <ArrowLeft size={16} />
        Back to worker
    </a>

    <AsyncDataView data={runData}>
        {#if runData.data}
            {@const run = runData.data}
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
                        {formatStatus(run.status)}
                    </span>
                    <button
                        type="button"
                        onclick={refreshRun}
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
                {#if outputError}
                    <p
                        role="alert"
                        class="rounded-[3px] border border-danger/30 bg-danger-soft p-3 text-sm text-danger"
                    >
                        {outputError}
                    </p>
                {/if}
                {#if logEntries.length > 0}
                    <div
                        bind:this={outputContainer}
                        class="max-h-[60vh] overflow-auto rounded-[3px] border border-outline bg-surface-raised"
                    >
                        {#each logEntries as entry (entry.id)}
                            {#if entry.kind === "output"}
                                <div class="border-b border-outline last:border-b-0">
                                    <div
                                        class="flex items-center justify-between bg-surface-sunken px-3 py-1.5 text-xs"
                                    >
                                        <span class="font-mono text-on-surface">
                                            {entry.chunk.stream}
                                        </span>
                                        <span class="font-mono text-on-surface-muted">
                                            #{entry.chunk.sequence}
                                        </span>
                                    </div>
                                    <pre
                                        class="overflow-x-auto p-3 font-mono text-xs leading-relaxed break-words whitespace-pre-wrap text-on-surface">{entry
                                            .chunk.data}</pre>
                                </div>
                            {:else}
                                <div
                                    class="border-b border-outline bg-surface-sunken/50 px-3 py-2 text-xs text-on-surface-muted"
                                >
                                    <span class="font-semibold text-on-surface">[heartbeat]</span>
                                    <span class="ml-2">
                                        {formatDate(entry.sentAt)} — Supervisor heartbeat received
                                    </span>
                                </div>
                            {/if}
                        {/each}
                    </div>
                {:else if loadingOutput}
                    <div
                        class="rounded-[3px] border border-dashed border-outline bg-surface-raised p-4 text-sm text-on-surface-muted"
                    >
                        Loading execution output…
                    </div>
                {:else}
                    <div
                        class="rounded-[3px] border border-dashed border-outline bg-surface-raised p-4 text-sm text-on-surface-muted"
                    >
                        No output has been recorded for this run.
                    </div>
                {/if}
            </section>
            \n
        {/if}
    </AsyncDataView>
</div>
