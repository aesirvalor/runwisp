<!-- SPDX-FileCopyrightText: PoppyCake, s.r.o. -->
<!-- SPDX-License-Identifier: GPL-3.0-or-later -->

<script lang="ts">
    import { onMount } from "svelte";
    import { resolve } from "$app/paths";
    import { Copy, KeyRound, Plus, Server } from "@lucide/svelte";
    import { EmptyState, PageHeader } from "@runwisp/ui";
    import AsyncDataView from "$lib/components/AsyncDataView.svelte";
    import { workersApi } from "$lib/api";
    import { appEventStream } from "$lib/stores/app-stream";
    import { AsyncData } from "$lib/utils/async-data.svelte";

    const workersData = new AsyncData(() => workersApi.getAll());

    let createFormOpen = $state(false);
    let createBusy = $state(false);
    let createError = $state<string | null>(null);
    let createForm = $state({ id: "", name: "" });
    let createdCredential = $state<{
        workerId: string;
        credentialId: string;
        token: string;
    } | null>(null);
    let copiedToken = $state(false);

    async function createWorker() {
        if (createBusy) return;
        createBusy = true;
        createError = null;
        copiedToken = false;
        try {
            const credential = await workersApi.createWorker(createForm);
            createdCredential = credential;
            createForm = { id: "", name: "" };
            createFormOpen = false;
            await workersData.fetch();
        } catch (error) {
            createError = error instanceof Error ? error.message : "Failed to register worker.";
        } finally {
            createBusy = false;
        }
    }

    async function copyWorkerToken() {
        if (!createdCredential) return;
        try {
            await navigator.clipboard.writeText(createdCredential.token);
            copiedToken = true;
        } catch {
            createError = "Could not access the clipboard. Copy the token manually.";
        }
    }

    $effect(() => {
        void workersData.fetch();
    });

    onMount(() => {
        let active = true;
        const refresh = () => {
            if (active) void workersData.fetch();
        };
        const unsubscribeWorker = appEventStream.subscribe("worker.updated", refresh);
        const unsubscribeExecution = appEventStream.subscribe("worker.execution.updated", refresh);
        const poll = setInterval(refresh, 5_000);
        return () => {
            active = false;
            clearInterval(poll);
            unsubscribeWorker();
            unsubscribeExecution();
        };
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

    <div class="flex flex-wrap justify-end gap-2">
        <button
            type="button"
            onclick={() => {
                createFormOpen = !createFormOpen;
                createError = null;
            }}
            disabled={createBusy}
            class="inline-flex items-center gap-2 rounded-[3px] bg-primary px-3 py-2 text-sm font-medium text-on-primary transition-opacity hover:opacity-90 disabled:cursor-not-allowed disabled:opacity-50"
        >
            <Plus size={16} />
            Register worker
        </button>
    </div>

    {#if createError}
        <p
            role="alert"
            class="rounded-[3px] border border-danger/30 bg-danger-soft p-3 text-sm text-danger"
        >
            {createError}
        </p>
    {/if}

    {#if createFormOpen}
        <form
            class="space-y-3 rounded-[3px] border border-outline bg-surface-raised p-4 shadow-card"
            onsubmit={(event) => {
                event.preventDefault();
                void createWorker();
            }}
        >
            <h2 class="font-semibold text-on-surface">Register a worker</h2>
            <p class="text-sm text-on-surface-muted">
                Create a stable Worker ID and issue its first authentication credential.
            </p>
            <div class="grid gap-3 sm:grid-cols-2">
                <label class="space-y-1 text-sm text-on-surface">
                    <span class="block text-xs text-on-surface-muted">Worker ID</span>
                    <input
                        required
                        minlength="1"
                        maxlength="128"
                        pattern="[A-Za-z0-9][A-Za-z0-9._-]*"
                        bind:value={createForm.id}
                        class="w-full rounded-[3px] border border-outline bg-surface px-3 py-2 font-mono text-sm text-on-surface outline-none focus:border-primary"
                        placeholder="worker-backup-01"
                    />
                    <span class="block text-xs text-on-surface-faint">
                        Letters, numbers, dots, underscores and hyphens.
                    </span>
                </label>
                <label class="space-y-1 text-sm text-on-surface">
                    <span class="block text-xs text-on-surface-muted">Display name</span>
                    <input
                        required
                        maxlength="255"
                        bind:value={createForm.name}
                        class="w-full rounded-[3px] border border-outline bg-surface px-3 py-2 text-sm text-on-surface outline-none focus:border-primary"
                        placeholder="Database backup worker"
                    />
                </label>
            </div>
            <div class="flex flex-wrap justify-end gap-2">
                <button
                    type="button"
                    onclick={() => (createFormOpen = false)}
                    disabled={createBusy}
                    class="rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface hover:bg-surface-sunken disabled:opacity-50"
                >
                    Cancel
                </button>
                <button
                    type="submit"
                    disabled={createBusy}
                    class="rounded-[3px] bg-primary px-3 py-2 text-sm font-medium text-on-primary hover:opacity-90 disabled:opacity-50"
                >
                    {createBusy ? "Registering…" : "Register worker"}
                </button>
            </div>
        </form>
    {/if}

    {#if createdCredential}
        <section class="rounded-[3px] border border-warning/40 bg-surface-raised p-4 shadow-card">
            <div class="flex items-start gap-2">
                <KeyRound size={18} class="mt-0.5 shrink-0 text-warning" />
                <div class="min-w-0 flex-1">
                    <h2 class="font-semibold text-on-surface">
                        Worker registered — save this token now
                    </h2>
                    <p class="mt-1 text-sm text-on-surface-muted">
                        This credential is shown only once. The Controller stores only its hash, so
                        it cannot be retrieved later.
                    </p>
                </div>
            </div>
            <p class="mt-3 text-xs text-on-surface-faint">Worker ID</p>
            <p class="font-mono text-sm text-on-surface">{createdCredential.workerId}</p>
            <code
                class="mt-3 block overflow-x-auto rounded-[3px] bg-surface-sunken p-3 font-mono text-xs break-all text-on-surface"
            >
                {createdCredential.token}
            </code>
            <div class="mt-3 flex flex-wrap items-center gap-3">
                <button
                    type="button"
                    onclick={() => void copyWorkerToken()}
                    class="inline-flex items-center gap-2 rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface hover:bg-surface-sunken"
                >
                    <Copy size={16} />
                    {copiedToken ? "Copied" : "Copy token"}
                </button>
                <a
                    href={resolve("/workers/[workerId]", { workerId: createdCredential.workerId })}
                    class="text-sm text-primary underline underline-offset-2"
                >
                    Open worker details
                </a>
                <button
                    type="button"
                    onclick={() => (createdCredential = null)}
                    class="text-sm text-on-surface-muted underline underline-offset-2"
                >
                    Hide token
                </button>
            </div>
        </section>
    {/if}

    <AsyncDataView data={workersData}>
        {#if (workersData.data ?? []).length === 0}
            <div class="rounded-[3px] border border-dashed border-outline bg-surface-raised">
                <EmptyState
                    title="No workers registered"
                    description="Register a worker to issue its first credential, then configure the worker process to connect to this controller."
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
