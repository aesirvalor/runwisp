<!-- SPDX-FileCopyrightText: PoppyCake, s.r.o. -->
<!-- SPDX-License-Identifier: GPL-3.0-or-later -->

<script lang="ts">
    import { resolve } from "$app/paths";
    import { page } from "$app/stores";
    import { ArrowLeft, Server } from "@lucide/svelte";
    import { EmptyState, PageHeader } from "@runwisp/ui";
    import AsyncDataView from "$lib/components/AsyncDataView.svelte";
    import { workersApi } from "$lib/api";
    import { AsyncData } from "$lib/utils/async-data.svelte";

    const workerId = $derived($page.params.workerId);
    const workerData = new AsyncData(async () => {
        if (!workerId) {
            throw new Error("Worker ID is missing from the route.");
        }

        const [worker, executions] = await Promise.all([
            workersApi.getById(workerId),
            workersApi.getExecutionDefinitions(workerId),
        ]);
        return { worker, executions };
    });

    $effect(() => {
        if (workerId) void workerData.fetch();
    });

    function formatDate(value: string | undefined): string {
        if (!value) return "Never";
        const date = new Date(value);
        return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString();
    }
</script>

<div class="mx-auto max-w-5xl space-y-4">
    <a
        href={resolve("/workers")}
        class="inline-flex items-center gap-2 text-sm text-on-surface-muted transition-colors hover:text-on-surface"
    >
        <ArrowLeft size={16} />
        Back to workers
    </a>

    <AsyncDataView data={workerData}>
        {#if workerData.data}
            {@const worker = workerData.data.worker}
            {@const executions = workerData.data.executions}

            <PageHeader title={worker.name}>
                {#snippet subtitle()}
                    Worker details and scheduled executions
                {/snippet}
            </PageHeader>

            <section class="rounded-[3px] border border-outline bg-surface-raised p-4 shadow-card">
                <div class="flex flex-wrap items-start justify-between gap-3">
                    <div class="flex min-w-0 items-start gap-3">
                        <div class="rounded-[3px] bg-surface-sunken p-2 text-on-surface-muted">
                            <Server size={20} />
                        </div>
                        <div class="min-w-0">
                            <h2 class="font-semibold text-on-surface">Worker identity</h2>
                            <p class="mt-1 font-mono text-xs break-all text-on-surface-muted">
                                {worker.id}
                            </p>
                        </div>
                    </div>
                    <span
                        class="rounded-[3px] px-2 py-1 font-mono text-xs font-medium {worker.status ===
                        'online'
                            ? 'bg-success-soft text-success-soft-text'
                            : 'bg-surface-sunken text-on-surface-muted'}"
                    >
                        {worker.status}
                    </span>
                </div>

                <div class="mt-4 grid grid-cols-2 gap-x-4 gap-y-4 text-sm sm:grid-cols-4">
                    <div>
                        <p class="text-xs text-on-surface-faint">Host</p>
                        <p class="mt-1 break-all text-on-surface">{worker.host || "—"}</p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Platform</p>
                        <p class="mt-1 text-on-surface">
                            {worker.os || "—"} / {worker.arch || "—"}
                        </p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Version</p>
                        <p class="mt-1 text-on-surface">{worker.version || "—"}</p>
                    </div>
                    <div>
                        <p class="text-xs text-on-surface-faint">Active executions</p>
                        <p class="mt-1 font-mono text-on-surface tabular-nums">
                            {worker.activeCount} / {worker.concurrency}
                        </p>
                    </div>
                </div>

                <div
                    class="mt-4 grid gap-3 border-t border-outline pt-3 text-xs text-on-surface-muted sm:grid-cols-2"
                >
                    <div>
                        <p class="text-on-surface-faint">Connected</p>
                        <p class="mt-1">{formatDate(worker.connectedAt)}</p>
                    </div>
                    <div>
                        <p class="text-on-surface-faint">Last heartbeat</p>
                        <p class="mt-1">{formatDate(worker.lastHeartbeatAt)}</p>
                    </div>
                    <div>
                        <p class="text-on-surface-faint">Created</p>
                        <p class="mt-1">{formatDate(worker.createdAt)}</p>
                    </div>
                    <div>
                        <p class="text-on-surface-faint">Last updated</p>
                        <p class="mt-1">{formatDate(worker.updatedAt)}</p>
                    </div>
                </div>

                {#if worker.status !== "online" && worker.disconnectReason}
                    <p class="mt-3 border-t border-outline pt-3 text-sm text-on-surface-muted">
                        Disconnect reason: {worker.disconnectReason}
                    </p>
                {/if}

                {#if worker.capabilities?.length}
                    <div class="mt-3 border-t border-outline pt-3">
                        <p class="text-xs text-on-surface-faint">Capabilities</p>
                        <p class="mt-1 text-sm break-words text-on-surface">
                            {worker.capabilities.join(", ")}
                        </p>
                    </div>
                {/if}
            </section>

            <section class="space-y-3">
                <div class="flex items-center justify-between gap-3">
                    <div>
                        <h2 class="font-semibold text-on-surface">Scheduled executions</h2>
                        <p class="mt-1 text-sm text-on-surface-muted">
                            Executions assigned permanently to this worker
                        </p>
                    </div>
                    <span
                        class="rounded-[3px] bg-surface-sunken px-2 py-1 font-mono text-xs text-on-surface-muted"
                    >
                        {executions.length}
                    </span>
                </div>

                {#if executions.length === 0}
                    <div
                        class="rounded-[3px] border border-dashed border-outline bg-surface-raised"
                    >
                        <EmptyState
                            title="No executions configured"
                            description="There are no scheduled executions assigned to this worker yet."
                            icon={Server}
                        />
                    </div>
                {:else}
                    {#each executions as execution (execution.id)}
                        <article
                            class="rounded-[3px] border border-outline bg-surface-raised p-4 shadow-card"
                        >
                            <div class="flex flex-wrap items-start justify-between gap-3">
                                <div class="min-w-0">
                                    <h3 class="font-semibold text-on-surface">{execution.name}</h3>
                                    <p
                                        class="mt-1 font-mono text-xs break-all text-on-surface-muted"
                                    >
                                        {execution.id}
                                    </p>
                                </div>
                                <span
                                    class="rounded-[3px] px-2 py-1 font-mono text-xs font-medium {execution.enabled
                                        ? 'bg-success-soft text-success-soft-text'
                                        : 'bg-surface-sunken text-on-surface-muted'}"
                                >
                                    {execution.enabled ? "enabled" : "disabled"}
                                </span>
                            </div>

                            <div class="mt-3 grid gap-3 text-sm sm:grid-cols-2">
                                <div>
                                    <p class="text-xs text-on-surface-faint">Schedule</p>
                                    <p class="mt-1 font-mono text-on-surface">{execution.cron}</p>
                                </div>
                                <div>
                                    <p class="text-xs text-on-surface-faint">Updated</p>
                                    <p class="mt-1 text-on-surface">
                                        {formatDate(execution.updatedAt)}
                                    </p>
                                </div>
                            </div>

                            <div class="mt-3 border-t border-outline pt-3">
                                <p class="text-xs text-on-surface-faint">Command</p>
                                <pre
                                    class="mt-2 overflow-x-auto rounded-[3px] bg-surface-sunken p-3 font-mono text-xs break-words whitespace-pre-wrap text-on-surface">{execution.command}</pre>
                            </div>
                        </article>
                    {/each}
                {/if}
            </section>
        {/if}
    </AsyncDataView>
</div>
