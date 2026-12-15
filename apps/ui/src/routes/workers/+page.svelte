<!-- SPDX-FileCopyrightText: PoppyCake, s.r.o. -->
<!-- SPDX-License-Identifier: GPL-3.0-or-later -->

<script lang="ts">
    import { resolve } from "$app/paths";
    import { Server } from "@lucide/svelte";
    import { EmptyState, PageHeader } from "@runwisp/ui";
    import AsyncDataView from "$lib/components/AsyncDataView.svelte";
    import { workersApi } from "$lib/api";
    import { AsyncData } from "$lib/utils/async-data.svelte";

    const workersData = new AsyncData(() => workersApi.getAll());

    $effect(() => {
        void workersData.fetch();
    });

    function formatDate(value: string | undefined): string {
        if (!value) return "Never";
        const date = new Date(value);
        return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString();
    }
</script>

<div class="mx-auto max-w-5xl space-y-4">
    <PageHeader title="Workers">
        {#snippet subtitle()}
            Registered remote workers and their latest reported connection state
        {/snippet}
    </PageHeader>

    <AsyncDataView data={workersData}>
        {#if (workersData.data ?? []).length === 0}
            <div class="rounded-[3px] border border-dashed border-outline bg-surface-raised">
                <EmptyState
                    title="No workers registered"
                    description="Register a worker through the Workers API before assigning remote executions."
                    icon={Server}
                />
            </div>
        {:else}
            <div class="space-y-3">
                {#each workersData.data ?? [] as worker (worker.id)}
                    <a
                        href={resolve("/workers/[workerId]", { workerId: worker.id })}
                        class="block rounded-[3px] border border-outline bg-surface-raised p-4 shadow-card transition-colors hover:border-primary focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-primary"
                    >
                        <div class="flex flex-wrap items-start justify-between gap-3">
                            <div class="min-w-0">
                                <h2 class="font-semibold text-on-surface">{worker.name}</h2>
                                <p class="mt-1 font-mono text-xs break-all text-on-surface-muted">
                                    {worker.id}
                                </p>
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

                        <div class="mt-4 grid grid-cols-2 gap-x-4 gap-y-3 text-sm sm:grid-cols-4">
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
                                <p class="text-xs text-on-surface-faint">Executions</p>
                                <p class="mt-1 font-mono text-on-surface tabular-nums">
                                    {worker.activeCount} / {worker.concurrency}
                                </p>
                            </div>
                        </div>

                        <div
                            class="mt-4 flex flex-wrap gap-x-6 gap-y-1 border-t border-outline pt-3 text-xs text-on-surface-muted"
                        >
                            <span>Last heartbeat: {formatDate(worker.lastHeartbeatAt)}</span>
                            <span>Connected: {formatDate(worker.connectedAt)}</span>
                        </div>
                        {#if worker.status !== "online" && worker.disconnectReason}
                            <p class="mt-2 text-xs text-on-surface-muted">
                                Disconnect reason: {worker.disconnectReason}
                            </p>
                        {/if}
                    </a>
                {/each}
            </div>
        {/if}
    </AsyncDataView>
</div>
