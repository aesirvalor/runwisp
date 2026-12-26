<!-- SPDX-FileCopyrightText: PoppyCake, s.r.o. -->
<!-- SPDX-License-Identifier: GPL-3.0-or-later -->

<script lang="ts">
    import { onMount } from "svelte";
    import { resolve } from "$app/paths";
    import { page } from "$app/stores";
    import { ArrowLeft, Copy, KeyRound, Pencil, Play, Plus, Server, Trash } from "@lucide/svelte";
    import { EmptyState, PageHeader } from "@runwisp/ui";
    import AsyncDataView from "$lib/components/AsyncDataView.svelte";
    import { authApi, workersApi } from "$lib/api";
    import { appEventStream } from "$lib/stores/app-stream";
    import { AsyncData } from "$lib/utils/async-data.svelte";
    import { SvelteDate } from "svelte/reactivity";

    const workerId = $derived($page.params.workerId);
    const workerData = new AsyncData(async () => {
        if (!workerId) {
            throw new Error("Worker ID is missing from the route.");
        }

        const [worker, executions, credentials, runsResponse] = await Promise.all([
            workersApi.getById(workerId),
            workersApi.getExecutionDefinitions(workerId),
            workersApi.getCredentials(workerId),
            workersApi.getRuns(workerId),
        ]);
        return {
            worker,
            executions,
            credentials,
            runs: runsResponse.items ?? [],
            nextRunsOffset: runsResponse.nextOffset ?? null,
        };
    });

    let newCredential = $state<{ credentialId: string; token: string } | null>(null);
    let credentialBusy = $state(false);
    let revokingCredentialId = $state<string | null>(null);
    let credentialError = $state<string | null>(null);
    let copiedToken = $state(false);

    type WorkerRun = NonNullable<Awaited<ReturnType<typeof workersApi.getRuns>>["items"]>[number];
    let runHistory = $state<WorkerRun[]>([]);
    let nextRunsOffset = $state<number | null>(null);
    let loadingOlderRuns = $state(false);
    let runsError = $state<string | null>(null);
    type RunDateFilter = "all" | "today" | "yesterday" | "7d" | "custom";
    let runDateFilter = $state<RunDateFilter>("all");
    let customFrom = $state("");
    let customTo = $state("");
    let applyingRunFilter = $state(false);
    let logExportOpen = $state(false);
    let logExportLoading = $state(false);
    let logExportDownloading = $state(false);
    let logExportError = $state<string | null>(null);
    let logExportRuns = $state<WorkerRun[]>([]);
    let logExportTaskName = $state("");
    let logExportFrom = $state("");
    let logExportTo = $state("");

    const availableLogDates = $derived(
        [
            ...new Set(
                logExportRuns
                    .filter(
                        (run) =>
                            run.executionName === logExportTaskName && run.lastOutputSequence >= 0,
                    )
                    .map((run) => localDateKey(run.dispatchedAt)),
            ),
        ].sort(),
    );

    const commandPlaceholder = "#!/usr/bin/env bash\nset -euo pipefail\n";

    type ExecutionForm = { name: string; cron: string; command: string; enabled: boolean };
    let executionFormOpen = $state(false);
    let editingExecutionId = $state<string | null>(null);
    let executionForm = $state<ExecutionForm>({
        name: "",
        cron: "",
        command: "",
        enabled: true,
    });
    let executionBusy = $state(false);
    let executionActionId = $state<string | null>(null);
    let executionError = $state<string | null>(null);
    let commandUnlocked = $state(false);
    let passwordDialogOpen = $state(false);
    let passwordValue = $state("");
    let passwordError = $state<string | null>(null);
    let passwordBusy = $state(false);
    let pendingCommandAction = $state<"reveal" | "create" | "edit" | "removeCredential" | null>(null);
    let pendingCredentialId = $state<string | null>(null);
    let removingCredentialId = $state<string | null>(null);
    let pendingEditExecution = $state<{
        id: string;
        name: string;
        cron: string;
        command: string;
        enabled: boolean;
    } | null>(null);
    let commandUnlockTimer: ReturnType<typeof setTimeout> | undefined;

    function clearCommandUnlock() {
        if (commandUnlockTimer) clearTimeout(commandUnlockTimer);
        commandUnlockTimer = undefined;
        commandUnlocked = false;
    }

    function grantCommandUnlock() {
        clearCommandUnlock();
        commandUnlocked = true;
        commandUnlockTimer = setTimeout(clearCommandUnlock, 60_000);
    }

    function requestCommandAccess(
        action: "reveal" | "create" | "edit" | "removeCredential",
        execution?: { id: string; name: string; cron: string; command: string; enabled: boolean },
    ) {
        if (commandUnlocked) {
            if (action === "create") openCreateExecutionForm();
            if (action === "edit" && execution) openEditExecutionForm(execution);
            if (action === "removeCredential" && pendingCredentialId)
                void performRemoveCredential(pendingCredentialId);
            pendingEditExecution = null;
            if (action === "reveal") commandUnlocked = true;
            return;
        }
        pendingCommandAction = action;
        pendingEditExecution = execution ?? null;
        passwordValue = "";
        passwordError = null;
        passwordDialogOpen = true;
    }

    async function verifyCommandPassword() {
        if (passwordBusy || !passwordValue) return;
        passwordBusy = true;
        passwordError = null;
        const password = passwordValue;
        passwordValue = "";
        try {
            await authApi.verifyPassword(password);
            grantCommandUnlock();
            passwordDialogOpen = false;
            const action = pendingCommandAction;
            pendingCommandAction = null;
            if (action === "create") openCreateExecutionForm();
            if (action === "edit" && pendingEditExecution)
                openEditExecutionForm(pendingEditExecution);
            if (action === "removeCredential" && pendingCredentialId)
                await performRemoveCredential(pendingCredentialId);
            pendingCredentialId = null;
            pendingEditExecution = null;
        } catch (error) {
            passwordError =
                error instanceof Error ? error.message : "Password verification failed.";
        } finally {
            passwordBusy = false;
        }
    }

    $effect(() => {
        if (workerId) {
            clearCommandUnlock();
            passwordDialogOpen = false;
            passwordValue = "";
            pendingCommandAction = null;
            pendingCredentialId = null;
            pendingEditExecution = null;
            newCredential = null;
            credentialError = null;
            void workerData.fetch();
        }
    });

    onMount(() => {
        let active = true;
        const refresh = (data: string) => {
            if (!active) return;
            try {
                const event = JSON.parse(data) as { workerId?: string };
                if (event.workerId === workerId) void workerData.fetch();
            } catch {
                // Ignore malformed or unrelated SSE payloads.
            }
        };
        const unsubscribeWorker = appEventStream.subscribe("worker.updated", refresh);
        const unsubscribeExecution = appEventStream.subscribe("worker.execution.updated", refresh);
        const poll = setInterval(() => {
            if (active) void workerData.fetch();
        }, 5_000);
        return () => {
            active = false;
            clearInterval(poll);
            unsubscribeWorker();
            unsubscribeExecution();
            clearCommandUnlock();
        };
    });

    $effect(() => {
        const data = workerData.data;
        if (data) {
            runHistory = data.runs;
            nextRunsOffset = data.nextRunsOffset;
            runsError = null;
        }
    });

    function localDayStart(date: Date): Date {
        return new SvelteDate(date.getFullYear(), date.getMonth(), date.getDate());
    }

    function getRunDateBounds(): { from?: string; to?: string } {
        const today = localDayStart(new SvelteDate());
        const tomorrow = new SvelteDate(today);
        tomorrow.setDate(tomorrow.getDate() + 1);

        if (runDateFilter === "today") {
            return { from: today.toISOString(), to: tomorrow.toISOString() };
        }
        if (runDateFilter === "yesterday") {
            const yesterday = new SvelteDate(today);
            yesterday.setDate(yesterday.getDate() - 1);
            return { from: yesterday.toISOString(), to: today.toISOString() };
        }
        if (runDateFilter === "7d") {
            const sevenDaysAgo = new SvelteDate(today);
            sevenDaysAgo.setDate(sevenDaysAgo.getDate() - 6);
            return { from: sevenDaysAgo.toISOString(), to: tomorrow.toISOString() };
        }
        if (runDateFilter === "custom") {
            const bounds: { from?: string; to?: string } = {};
            if (customFrom) {
                const [year, month, day] = customFrom.split("-").map(Number) as [
                    number,
                    number,
                    number,
                ];
                bounds.from = new SvelteDate(year, month - 1, day).toISOString();
            }
            if (customTo) {
                const [year, month, day] = customTo.split("-").map(Number) as [
                    number,
                    number,
                    number,
                ];
                const end = new SvelteDate(year, month - 1, day + 1);
                bounds.to = end.toISOString();
            }
            return bounds;
        }
        return {};
    }

    async function applyRunDateFilter() {
        if (!workerId || applyingRunFilter) return;
        const bounds = getRunDateBounds();
        if (bounds.from && bounds.to && new Date(bounds.from) >= new Date(bounds.to)) {
            runsError = "The start date must be on or before the end date.";
            return;
        }
        applyingRunFilter = true;
        runsError = null;
        try {
            const response = await workersApi.getRuns(workerId, 50, 0, bounds);
            runHistory = response.items ?? [];
            nextRunsOffset = response.nextOffset ?? null;
        } catch (error) {
            runsError = error instanceof Error ? error.message : "Failed to filter run history.";
        } finally {
            applyingRunFilter = false;
        }
    }

    async function loadOlderRuns() {
        if (!workerId || nextRunsOffset === null || loadingOlderRuns) return;
        loadingOlderRuns = true;
        runsError = null;
        try {
            const response = await workersApi.getRuns(
                workerId,
                50,
                nextRunsOffset,
                getRunDateBounds(),
            );
            runHistory = [...runHistory, ...(response.items ?? [])];
            nextRunsOffset = response.nextOffset ?? null;
        } catch (error) {
            runsError = error instanceof Error ? error.message : "Failed to load older runs.";
        } finally {
            loadingOlderRuns = false;
        }
    }

    function localDateKey(value: string): string {
        const date = new Date(value);
        return [
            date.getFullYear(),
            String(date.getMonth() + 1).padStart(2, "0"),
            String(date.getDate()).padStart(2, "0"),
        ].join("-");
    }

    function selectLogExportTask(taskName: string) {
        logExportTaskName = taskName;
        const dates = [
            ...new Set(
                logExportRuns
                    .filter((run) => run.executionName === taskName && run.lastOutputSequence >= 0)
                    .map((run) => localDateKey(run.dispatchedAt)),
            ),
        ].sort();
        logExportFrom = dates[0] ?? "";
        logExportTo = dates[dates.length - 1] ?? "";
    }

    async function openLogExport() {
        if (!workerId || logExportLoading) return;
        logExportOpen = true;
        logExportLoading = true;
        logExportError = null;
        try {
            const allRuns: WorkerRun[] = [];
            let offset = 0;
            while (true) {
                const response = await workersApi.getRuns(workerId, 100, offset);
                allRuns.push(...(response.items ?? []));
                if (response.nextOffset === null || response.nextOffset === undefined) break;
                offset = response.nextOffset;
            }
            logExportRuns = allRuns.filter((run) => run.lastOutputSequence >= 0);
            const names = [...new Set(logExportRuns.map((run) => run.executionName))].sort();
            const firstName = names[0];
            if (firstName !== undefined) selectLogExportTask(firstName);
            else {
                logExportTaskName = "";
                logExportFrom = "";
                logExportTo = "";
            }
        } catch (error) {
            logExportError =
                error instanceof Error ? error.message : "Failed to load available logs.";
        } finally {
            logExportLoading = false;
        }
    }

    function getSelectedLogRuns(): WorkerRun[] {
        return logExportRuns
            .filter((run) => run.executionName === logExportTaskName)
            .filter((run) => {
                const date = localDateKey(run.dispatchedAt);
                return date >= logExportFrom && date <= logExportTo;
            })
            .sort(
                (a, b) => new Date(a.dispatchedAt).getTime() - new Date(b.dispatchedAt).getTime(),
            );
    }

    async function collectRunLog(run: WorkerRun): Promise<string> {
        if (!workerId) return "";
        const output: string[] = [];
        let afterSequence = -1;

        while (afterSequence < run.lastOutputSequence) {
            const page = await workersApi.getRunOutput(workerId, run.runId, afterSequence, 512);
            const items = page.items ?? [];
            if (items.length === 0) break;

            for (const chunk of items) {
                output.push(
                    "[" +
                        formatDate(run.startedAt ?? run.dispatchedAt) +
                        "] [" +
                        chunk.stream.toUpperCase() +
                        "]\n" +
                        chunk.data,
                );
            }
            const lastItem = items.at(-1);
            if (!lastItem) break;
            afterSequence = lastItem.sequence;
            if (items.length < 512) break;
        }

        if (output.length === 0) return "";
        return (
            "===== " +
            run.executionName +
            " | " +
            run.runId +
            " | " +
            formatDate(run.dispatchedAt) +
            " | " +
            run.status +
            " =====\n" +
            output.join("")
        );
    }

    function triggerLogDownload(sections: string[]) {
        const blob = new Blob([sections.join("\n\n")], {
            type: "text/plain;charset=utf-8",
        });
        const url = URL.createObjectURL(blob);
        const link = document.createElement("a");
        const now = new Date();
        const downloadDate =
            String(now.getDate()).padStart(2, "0") +
            String(now.getMonth() + 1).padStart(2, "0") +
            now.getFullYear();
        const safePart = (value: string) =>
            value
                .trim()
                .replace(/[^a-zA-Z0-9._-]+/g, "-")
                .replace(/^-+|-+$/g, "") || "unknown";

        link.href = url;
        link.download =
            "log-" +
            safePart(workerData.data?.worker.name ?? workerId ?? "worker") +
            "-" +
            safePart(logExportTaskName) +
            "-" +
            downloadDate +
            ".log";
        document.body.appendChild(link);
        link.click();
        link.remove();
        URL.revokeObjectURL(url);
    }

    async function downloadWorkerLogs() {
        if (logExportDownloading || !workerId) return;
        if (!logExportTaskName || !logExportFrom || !logExportTo) return;
        if (logExportFrom > logExportTo) {
            logExportError = "The start date must be on or before the end date.";
            return;
        }

        logExportDownloading = true;
        logExportError = null;
        try {
            const runs = getSelectedLogRuns();
            if (runs.length === 0) {
                throw new Error("No logs are available in the selected date range.");
            }
            const sections = (await Promise.all(runs.map(collectRunLog))).filter(Boolean);
            if (sections.length === 0) {
                throw new Error("No output logs were found in the selected date range.");
            }
            triggerLogDownload(sections);
            logExportOpen = false;
        } catch (error) {
            logExportError =
                error instanceof Error ? error.message : "Failed to download worker logs.";
        } finally {
            logExportDownloading = false;
        }
    }

    async function createCredential() {
        if (!workerId || credentialBusy) return;
        credentialBusy = true;
        credentialError = null;
        copiedToken = false;
        try {
            const credential = await workersApi.createCredential(workerId);
            // The token is held only in component memory and is never fetched again.
            newCredential = {
                credentialId: credential.credentialId,
                token: credential.token,
            };
            await workerData.fetch();
        } catch (error) {
            credentialError =
                error instanceof Error ? error.message : "Failed to create credential.";
        } finally {
            credentialBusy = false;
        }
    }

    async function copyCredentialToken() {
        if (!newCredential) return;
        try {
            await navigator.clipboard.writeText(newCredential.token);
            copiedToken = true;
        } catch {
            credentialError = "Could not access the clipboard. Copy the token manually.";
        }
    }

    function requestRemoveCredential(credentialId: string) {
        pendingCredentialId = credentialId;
        requestCommandAccess("removeCredential");
    }

    async function performRemoveCredential(credentialId: string) {
        if (!workerId || removingCredentialId) return;
        if (!window.confirm("Permanently remove this credential and its credential history? This cannot be undone.")) {
            pendingCredentialId = null;
            return;
        }
        removingCredentialId = credentialId;
        credentialError = null;
        try {
            await workersApi.removeCredential(workerId, credentialId);
            if (newCredential?.credentialId === credentialId) newCredential = null;
            await workerData.fetch();
        } catch (error) {
            credentialError =
                error instanceof Error ? error.message : "Failed to remove credential.";
        } finally {
            removingCredentialId = null;
            pendingCredentialId = null;
        }
    }

    async function revokeCredential(credentialId: string) {
        if (!workerId || revokingCredentialId) return;
        if (!window.confirm("Revoke this credential? Workers using it will be disconnected.")) {
            return;
        }
        revokingCredentialId = credentialId;
        credentialError = null;
        try {
            await workersApi.revokeCredential(workerId, credentialId);
            if (newCredential?.credentialId === credentialId) newCredential = null;
            await workerData.fetch();
        } catch (error) {
            credentialError =
                error instanceof Error ? error.message : "Failed to revoke credential.";
        } finally {
            revokingCredentialId = null;
        }
    }

    function openCreateExecutionForm() {
        editingExecutionId = null;
        executionForm = { name: "", cron: "", command: "", enabled: true };
        executionError = null;
        executionFormOpen = true;
    }

    function openEditExecutionForm(execution: {
        id: string;
        name: string;
        cron: string;
        command: string;
        enabled: boolean;
    }) {
        if (!commandUnlocked) {
            requestCommandAccess("edit", execution);
            return;
        }
        editingExecutionId = execution.id;
        executionForm = {
            name: execution.name,
            cron: execution.cron,
            command: execution.command,
            enabled: execution.enabled,
        };
        executionError = null;
        executionFormOpen = true;
    }

    function closeExecutionForm() {
        if (executionBusy) return;
        executionFormOpen = false;
        editingExecutionId = null;
    }

    async function saveExecution() {
        if (!workerId || executionBusy) return;
        executionBusy = true;
        executionError = null;
        try {
            if (editingExecutionId) {
                await workersApi.updateExecutionDefinition(
                    workerId,
                    editingExecutionId,
                    executionForm,
                );
            } else {
                await workersApi.createExecutionDefinition(workerId, executionForm);
            }
            executionFormOpen = false;
            editingExecutionId = null;
            await workerData.fetch();
        } catch (error) {
            executionError =
                error instanceof Error ? error.message : "Failed to save execution definition.";
        } finally {
            executionBusy = false;
        }
    }

    async function deleteExecution(executionId: string, name: string) {
        if (!workerId || executionActionId) return;
        if (
            !window.confirm(
                `Delete scheduled execution "${name}"? Existing run history will be retained.`,
            )
        ) {
            return;
        }
        executionActionId = executionId;
        executionError = null;
        try {
            await workersApi.deleteExecutionDefinition(workerId, executionId);
            await workerData.fetch();
        } catch (error) {
            executionError =
                error instanceof Error ? error.message : "Failed to delete execution definition.";
        } finally {
            executionActionId = null;
        }
    }

    async function runExecutionNow(executionId: string) {
        if (!workerId || executionActionId || workerData.data?.worker.status !== "online") return;
        executionActionId = executionId;
        executionError = null;
        try {
            await workersApi.runExecutionNow(workerId, executionId);
            await workerData.fetch();
        } catch (error) {
            executionError =
                error instanceof Error ? error.message : "Failed to dispatch execution.";
        } finally {
            executionActionId = null;
        }
    }

    function formatStatus(status: string): string {
        return status
            .split("_")
            .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
            .join(" ");
    }

    function formatDate(value: string | undefined): string {
        if (!value) return "Never";
        const date = new Date(value);
        return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString();
    }

    function formatDuration(startedAt: string | undefined, finishedAt: string | undefined): string {
        if (!startedAt || !finishedAt) return "—";
        const duration = new Date(finishedAt).getTime() - new Date(startedAt).getTime();
        if (!Number.isFinite(duration) || duration < 0) return "—";
        if (duration < 1000) return `${duration} ms`;
        const seconds = Math.floor(duration / 1000);
        if (seconds < 60) return `${seconds}s`;
        const minutes = Math.floor(seconds / 60);
        if (minutes < 60) return `${minutes}m ${seconds % 60}s`;
        const hours = Math.floor(minutes / 60);
        return `${hours}h ${minutes % 60}m`;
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
            {@const credentials = workerData.data.credentials}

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
                <div class="flex flex-wrap items-center justify-between gap-3">
                    <div>
                        <h2 class="font-semibold text-on-surface">Credentials</h2>
                        <p class="mt-1 text-sm text-on-surface-muted">
                            Manage tokens used by workers to authenticate with this controller.
                        </p>
                    </div>
                    <button
                        type="button"
                        onclick={() => void createCredential()}
                        disabled={credentialBusy}
                        class="inline-flex items-center gap-2 rounded-[3px] bg-primary px-3 py-2 text-sm font-medium text-on-primary transition-opacity hover:opacity-90 disabled:cursor-not-allowed disabled:opacity-50"
                    >
                        <Plus size={16} />
                        {credentialBusy ? "Creating…" : "Create credential"}
                    </button>
                </div>

                {#if credentialError}
                    <p
                        role="alert"
                        class="rounded-[3px] border border-danger/30 bg-danger-soft p-3 text-sm text-danger"
                    >
                        {credentialError}
                    </p>
                {/if}

                {#if newCredential}
                    <div class="rounded-[3px] border border-warning/40 bg-surface-raised p-4">
                        <div class="flex items-start gap-2">
                            <KeyRound size={18} class="mt-0.5 shrink-0 text-warning" />
                            <div class="min-w-0 flex-1">
                                <h3 class="font-semibold text-on-surface">
                                    Copy this credential now
                                </h3>
                                <p class="mt-1 text-sm text-on-surface-muted">
                                    This token is shown only once. Store it securely; it cannot be
                                    viewed again.
                                </p>
                            </div>
                        </div>
                        <code
                            class="mt-3 block overflow-x-auto rounded-[3px] bg-surface-sunken p-3 font-mono text-xs break-all text-on-surface"
                        >
                            {newCredential.token}
                        </code>
                        <div class="mt-3 flex flex-wrap items-center gap-3">
                            <button
                                type="button"
                                onclick={() => void copyCredentialToken()}
                                class="inline-flex items-center gap-2 rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface transition-colors hover:bg-surface-sunken"
                            >
                                <Copy size={16} />
                                {copiedToken ? "Copied" : "Copy token"}
                            </button>
                            <button
                                type="button"
                                onclick={() => (newCredential = null)}
                                class="text-sm text-on-surface-muted underline underline-offset-2 hover:text-on-surface"
                            >
                                Hide token
                            </button>
                        </div>
                    </div>
                {/if}

                {#if credentials.length === 0}
                    <div
                        class="rounded-[3px] border border-dashed border-outline bg-surface-raised p-4 text-sm text-on-surface-muted"
                    >
                        No credentials have been issued for this worker.
                    </div>
                {:else}
                    <div
                        class="overflow-hidden rounded-[3px] border border-outline bg-surface-raised shadow-card"
                    >
                        {#each credentials as credential (credential.id)}
                            <div
                                class="flex flex-wrap items-center justify-between gap-3 border-b border-outline p-4 last:border-b-0"
                            >
                                <div class="min-w-0">
                                    <p class="font-mono text-xs break-all text-on-surface">
                                        {credential.id}
                                    </p>
                                    <div
                                        class="mt-2 flex flex-wrap gap-x-4 gap-y-1 text-xs text-on-surface-muted"
                                    >
                                        <span>Created: {formatDate(credential.createdAt)}</span>
                                        <span>Last used: {formatDate(credential.lastUsedAt)}</span>
                                        {#if credential.revokedAt}
                                            <span>Revoked: {formatDate(credential.revokedAt)}</span>
                                        {/if}
                                    </div>
                                </div>
                                {#if credential.revokedAt}
                                    <span
                                        class="rounded-[3px] bg-surface-sunken px-2 py-1 font-mono text-xs text-on-surface-muted"
                                    >
                                        revoked
                                    </span>
                                {:else}
                                    <div class="flex flex-wrap items-center gap-2">
                                        {#if credential.online}
                                            <span class="rounded-[3px] bg-success-soft px-2 py-1 font-mono text-xs text-success-soft-text">
                                                Online
                                            </span>
                                        {/if}
                                        <button
                                            type="button"
                                            onclick={() => void revokeCredential(credential.id)}
                                            disabled={revokingCredentialId !== null || removingCredentialId !== null}
                                            class="inline-flex items-center gap-2 rounded-[3px] border border-danger/40 px-3 py-2 text-sm text-danger transition-colors hover:bg-danger-soft disabled:cursor-not-allowed disabled:opacity-50"
                                        >
                                            <Trash size={16} />
                                            {revokingCredentialId === credential.id ? "Revoking…" : "Revoke"}
                                        </button>
                                        <button
                                            type="button"
                                            onclick={() => requestRemoveCredential(credential.id)}
                                            disabled={revokingCredentialId !== null || removingCredentialId !== null}
                                            class="inline-flex items-center gap-2 rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface transition-colors hover:bg-surface-sunken disabled:cursor-not-allowed disabled:opacity-50"
                                        >
                                            {removingCredentialId === credential.id ? "Removing…" : "Remove credential"}
                                        </button>
                                    </div>
                                {/if}
                            </div>
                        {/each}
                    </div>
                {/if}
            </section>

            <section class="space-y-3">
                <div class="flex flex-wrap items-center justify-between gap-3">
                    <div>
                        <h2 class="font-semibold text-on-surface">Recent run history</h2>
                        <p class="mt-1 text-sm text-on-surface-muted">
                            Execution runs assigned to this worker
                        </p>
                    </div>
                    <div class="flex items-center gap-2">
                        <button
                            type="button"
                            onclick={() => void openLogExport()}
                            class="rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface hover:bg-surface-sunken"
                        >
                            Download logs
                        </button>
                        <span
                            class="rounded-[3px] bg-surface-sunken px-2 py-1 font-mono text-xs text-on-surface-muted"
                        >
                            {runHistory.length}
                        </span>
                    </div>
                </div>

                <div
                    class="flex flex-wrap items-end gap-3 rounded-[3px] border border-outline bg-surface-raised p-3"
                >
                    <label class="flex flex-col gap-1 text-xs text-on-surface-muted">
                        Date range
                        <select
                            class="min-w-36 rounded-[3px] border border-outline bg-surface px-3 py-2 text-sm text-on-surface"
                            bind:value={runDateFilter}
                        >
                            <option value="all">All dates</option>
                            <option value="today">Today</option>
                            <option value="yesterday">Yesterday</option>
                            <option value="7d">Last 7 days</option>
                            <option value="custom">Custom range</option>
                        </select>
                    </label>
                    {#if runDateFilter === "custom"}
                        <label class="flex flex-col gap-1 text-xs text-on-surface-muted">
                            From
                            <input
                                type="date"
                                bind:value={customFrom}
                                class="rounded-[3px] border border-outline bg-surface px-3 py-2 text-sm text-on-surface"
                            />
                        </label>
                        <label class="flex flex-col gap-1 text-xs text-on-surface-muted">
                            To
                            <input
                                type="date"
                                bind:value={customTo}
                                class="rounded-[3px] border border-outline bg-surface px-3 py-2 text-sm text-on-surface"
                            />
                        </label>
                    {/if}
                    <button
                        type="button"
                        onclick={() => void applyRunDateFilter()}
                        disabled={applyingRunFilter || loadingOlderRuns}
                        class="rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface hover:bg-surface-sunken disabled:cursor-not-allowed disabled:opacity-50"
                    >
                        {applyingRunFilter ? "Applying…" : "Apply filter"}
                    </button>
                </div>

                {#if runHistory.length === 0}
                    <div
                        class="rounded-[3px] border border-dashed border-outline bg-surface-raised p-4 text-sm text-on-surface-muted"
                    >
                        No execution runs have been recorded for this worker yet.
                    </div>
                {:else}
                    <div
                        class="overflow-hidden rounded-[3px] border border-outline bg-surface-raised shadow-card"
                    >
                        {#each runHistory as run (run.runId)}
                            <article class="space-y-3 border-b border-outline p-4 last:border-b-0">
                                <div class="flex flex-wrap items-start justify-between gap-3">
                                    <div class="min-w-0">
                                        <h3 class="font-semibold text-on-surface">
                                            {run.executionName}
                                        </h3>
                                        <a
                                            href={resolve("/workers/[workerId]/runs/[runId]", {
                                                workerId: worker.id,
                                                runId: run.runId,
                                            })}
                                            class="mt-1 inline-block font-mono text-xs break-all text-primary underline-offset-2 hover:underline"
                                        >
                                            {run.runId}
                                        </a>
                                    </div>
                                    <span
                                        class="rounded-[3px] bg-surface-sunken px-2 py-1 font-mono text-xs text-on-surface"
                                    >
                                        {formatStatus(run.status)}
                                    </span>
                                </div>

                                <div class="grid gap-3 text-sm sm:grid-cols-3">
                                    <div>
                                        <p class="text-xs text-on-surface-faint">Dispatched</p>
                                        <p class="mt-1 text-on-surface">
                                            {formatDate(run.dispatchedAt)}
                                        </p>
                                    </div>
                                    <div>
                                        <p class="text-xs text-on-surface-faint">Started</p>
                                        <p class="mt-1 text-on-surface">
                                            {formatDate(run.startedAt)}
                                        </p>
                                    </div>
                                    <div>
                                        <p class="text-xs text-on-surface-faint">Finished</p>
                                        <p class="mt-1 text-on-surface">
                                            {formatDate(run.finishedAt)}
                                        </p>
                                    </div>
                                    <div>
                                        <p class="text-xs text-on-surface-faint">Duration</p>
                                        <p class="mt-1 font-mono text-on-surface">
                                            {formatDuration(run.startedAt, run.finishedAt)}
                                        </p>
                                    </div>
                                    {#if run.exitCode !== undefined && run.exitCode !== null}
                                        <div>
                                            <p class="text-xs text-on-surface-faint">Exit code</p>
                                            <p class="mt-1 font-mono text-on-surface">
                                                {run.exitCode}
                                            </p>
                                        </div>
                                    {/if}
                                </div>

                                {#if run.error || run.rejectionCode}
                                    <p class="border-t border-outline pt-3 text-sm text-danger">
                                        {run.error || `Rejected: ${run.rejectionCode}`}
                                    </p>
                                {/if}
                            </article>
                        {/each}
                    </div>
                    {#if runsError}
                        <p role="alert" class="text-sm text-danger">{runsError}</p>
                    {/if}
                    {#if nextRunsOffset !== null}
                        <button
                            type="button"
                            onclick={() => void loadOlderRuns()}
                            disabled={loadingOlderRuns}
                            class="rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface transition-colors hover:bg-surface-sunken disabled:cursor-not-allowed disabled:opacity-50"
                        >
                            {loadingOlderRuns ? "Loading…" : "Load older runs"}
                        </button>
                    {/if}
                {/if}
            </section>

            <section class="space-y-3">
                <div class="flex flex-wrap items-center justify-between gap-3">
                    <div>
                        <h2 class="font-semibold text-on-surface">Scheduled executions</h2>
                        <p class="mt-1 text-sm text-on-surface-muted">
                            Executions assigned permanently to this worker
                        </p>
                    </div>
                    <div class="flex items-center gap-3">
                        <span
                            class="rounded-[3px] bg-surface-sunken px-2 py-1 font-mono text-xs text-on-surface-muted"
                        >
                            {executions.length}
                        </span>
                        <button
                            type="button"
                            onclick={() => {
                                if (commandUnlocked) clearCommandUnlock();
                                else requestCommandAccess("reveal");
                            }}
                            class="rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface hover:bg-surface-sunken"
                        >
                            {commandUnlocked ? "Hide command box" : "Show command box"}
                        </button>
                        <button
                            type="button"
                            onclick={() => requestCommandAccess("create")}
                            class="inline-flex items-center gap-2 rounded-[3px] bg-primary px-3 py-2 text-sm font-medium text-on-primary transition-opacity hover:opacity-90"
                        >
                            <Plus size={16} />
                            Add execution
                        </button>
                    </div>
                </div>

                {#if executionError}
                    <p
                        role="alert"
                        class="rounded-[3px] border border-danger/30 bg-danger-soft p-3 text-sm text-danger"
                    >
                        {executionError}
                    </p>
                {/if}

                {#if executionFormOpen}
                    <form
                        class="space-y-3 rounded-[3px] border border-outline bg-surface-raised p-4 shadow-card"
                        onsubmit={(event) => {
                            event.preventDefault();
                            void saveExecution();
                        }}
                    >
                        <h3 class="font-semibold text-on-surface">
                            {editingExecutionId ? "Edit execution" : "Create execution"}
                        </h3>
                        <div class="grid gap-3 sm:grid-cols-2">
                            <label class="space-y-1 text-sm text-on-surface">
                                <span class="block text-xs text-on-surface-muted">Name</span>
                                <input
                                    required
                                    maxlength="255"
                                    bind:value={executionForm.name}
                                    class="w-full rounded-[3px] border border-outline bg-surface px-3 py-2 text-sm text-on-surface outline-none focus:border-primary"
                                    placeholder="Database backup"
                                />
                            </label>
                            <label class="space-y-1 text-sm text-on-surface">
                                <span class="block text-xs text-on-surface-muted">
                                    Cron schedule
                                </span>
                                <input
                                    required
                                    maxlength="255"
                                    bind:value={executionForm.cron}
                                    class="w-full rounded-[3px] border border-outline bg-surface px-3 py-2 font-mono text-sm text-on-surface outline-none focus:border-primary"
                                    placeholder="0 2 * * *"
                                />
                            </label>
                        </div>
                        <label class="block space-y-1 text-sm text-on-surface">
                            <span class="block text-xs text-on-surface-muted">
                                Command (Bash-compatible)
                            </span>
                            {#if commandUnlocked}
                                <textarea
                                    required
                                    maxlength="65536"
                                    rows="6"
                                    bind:value={executionForm.command}
                                    class="w-full resize-y rounded-[3px] border border-outline bg-surface px-3 py-2 font-mono text-xs text-on-surface outline-none focus:border-primary"
                                    placeholder={commandPlaceholder}></textarea>
                            {:else}
                                <p
                                    class="rounded-[3px] border border-outline bg-surface-sunken p-3 text-sm text-on-surface-muted"
                                >
                                    Command hidden. Verify your password to edit it.
                                </p>
                            {/if}
                        </label>
                        <label class="flex items-center gap-2 text-sm text-on-surface">
                            <input type="checkbox" bind:checked={executionForm.enabled} />
                            Enabled
                        </label>
                        <div class="flex flex-wrap justify-end gap-2">
                            <button
                                type="button"
                                onclick={closeExecutionForm}
                                disabled={executionBusy}
                                class="rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface hover:bg-surface-sunken disabled:opacity-50"
                            >
                                Cancel
                            </button>
                            <button
                                type="submit"
                                disabled={executionBusy || !commandUnlocked}
                                class="rounded-[3px] bg-primary px-3 py-2 text-sm font-medium text-on-primary hover:opacity-90 disabled:cursor-not-allowed disabled:opacity-50"
                            >
                                {executionBusy
                                    ? "Saving…"
                                    : editingExecutionId
                                      ? "Save changes"
                                      : "Create execution"}
                            </button>
                        </div>
                    </form>
                {/if}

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
                                {#if commandUnlocked}
                                    <pre
                                        class="mt-2 overflow-x-auto rounded-[3px] bg-surface-sunken p-3 font-mono text-xs break-words whitespace-pre-wrap text-on-surface">{execution.command}</pre>
                                {:else}
                                    <p class="mt-2 text-sm text-on-surface-muted">
                                        Command hidden. Verify your password to view it.
                                    </p>
                                {/if}
                            </div>
                            <div
                                class="mt-3 flex flex-wrap justify-end gap-2 border-t border-outline pt-3"
                            >
                                <button
                                    type="button"
                                    onclick={() => openEditExecutionForm(execution)}
                                    disabled={executionActionId !== null || executionFormOpen}
                                    class="inline-flex items-center gap-2 rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface hover:bg-surface-sunken disabled:cursor-not-allowed disabled:opacity-50"
                                >
                                    <Pencil size={15} />
                                    Edit
                                </button>
                                <button
                                    type="button"
                                    onclick={() => void runExecutionNow(execution.id)}
                                    disabled={worker.status !== "online" ||
                                        executionActionId !== null}
                                    title={worker.status !== "online"
                                        ? "Worker is offline"
                                        : "Run this execution now"}
                                    class="inline-flex items-center gap-2 rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface hover:bg-surface-sunken disabled:cursor-not-allowed disabled:opacity-50"
                                >
                                    <Play size={15} />
                                    {executionActionId === execution.id
                                        ? "Dispatching…"
                                        : "Run now"}
                                </button>
                                <button
                                    type="button"
                                    onclick={() =>
                                        void deleteExecution(execution.id, execution.name)}
                                    disabled={executionActionId !== null || executionFormOpen}
                                    class="inline-flex items-center gap-2 rounded-[3px] border border-danger/40 px-3 py-2 text-sm text-danger hover:bg-danger-soft disabled:cursor-not-allowed disabled:opacity-50"
                                >
                                    <Trash size={15} />
                                    Delete
                                </button>
                            </div>
                        </article>
                    {/each}
                {/if}
            </section>
        {/if}
    </AsyncDataView>

    {#if logExportOpen}
        <div class="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-4">
            <section
                class="w-full max-w-lg space-y-4 rounded-[3px] border border-outline bg-surface-raised p-5 shadow-card"
            >
                <div class="flex items-start justify-between gap-3">
                    <div>
                        <h2 class="font-semibold text-on-surface">Download execution logs</h2>
                        <p class="mt-1 text-sm text-on-surface-muted">
                            Combine saved stdout and stderr logs into one file.
                        </p>
                    </div>
                    <button
                        type="button"
                        onclick={() => (logExportOpen = false)}
                        class="text-sm text-on-surface-muted hover:text-on-surface"
                    >
                        Close
                    </button>
                </div>
                {#if logExportLoading}
                    <p class="text-sm text-on-surface-muted">Loading available log dates…</p>
                {:else if logExportRuns.length === 0}
                    <p class="rounded-[3px] bg-surface-sunken p-3 text-sm text-on-surface-muted">
                        No saved execution logs are available for this worker.
                    </p>
                {:else}
                    <label class="block space-y-1 text-sm text-on-surface">
                        <span class="text-xs text-on-surface-muted">Task name</span>
                        <select
                            value={logExportTaskName}
                            onchange={(event) => selectLogExportTask(event.currentTarget.value)}
                            class="w-full rounded-[3px] border border-outline bg-surface px-3 py-2 text-sm text-on-surface"
                        >
                            {#each [...new Set(logExportRuns.map((run) => run.executionName))].sort() as taskName (taskName)}
                                <option value={taskName}>{taskName}</option>
                            {/each}
                        </select>
                    </label>
                    <div class="space-y-2">
                        <p class="text-xs text-on-surface-muted">Available dates</p>
                        <div class="flex flex-wrap gap-2">
                            {#each availableLogDates as date (date)}
                                <span
                                    class="rounded-[3px] bg-surface-sunken px-2 py-1 font-mono text-xs text-on-surface"
                                >
                                    {date}
                                </span>
                            {/each}
                        </div>
                    </div>
                    {#if availableLogDates.length > 0}
                        <div class="grid gap-3 sm:grid-cols-2">
                            <label class="block space-y-1 text-sm text-on-surface">
                                <span class="text-xs text-on-surface-muted">From date</span>
                                <input
                                    type="date"
                                    min={availableLogDates[0]}
                                    max={availableLogDates[availableLogDates.length - 1]}
                                    bind:value={logExportFrom}
                                    class="w-full rounded-[3px] border border-outline bg-surface px-3 py-2 text-sm text-on-surface"
                                />
                            </label>
                            <label class="block space-y-1 text-sm text-on-surface">
                                <span class="text-xs text-on-surface-muted">To date</span>
                                <input
                                    type="date"
                                    min={availableLogDates[0]}
                                    max={availableLogDates[availableLogDates.length - 1]}
                                    bind:value={logExportTo}
                                    class="w-full rounded-[3px] border border-outline bg-surface px-3 py-2 text-sm text-on-surface"
                                />
                            </label>
                        </div>
                    {:else}
                        <p class="text-sm text-on-surface-muted">
                            This task has no saved output logs.
                        </p>
                    {/if}
                {/if}
                {#if logExportError}
                    <p role="alert" class="text-sm text-danger">{logExportError}</p>
                {/if}
                <div class="flex justify-end gap-2 border-t border-outline pt-3">
                    <button
                        type="button"
                        onclick={() => (logExportOpen = false)}
                        class="rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface"
                    >
                        Cancel
                    </button>
                    <button
                        type="button"
                        onclick={() => void downloadWorkerLogs()}
                        disabled={logExportLoading ||
                            logExportDownloading ||
                            logExportRuns.length === 0 ||
                            availableLogDates.length === 0 ||
                            !logExportFrom ||
                            !logExportTo}
                        class="rounded-[3px] bg-primary px-3 py-2 text-sm font-medium text-on-primary disabled:cursor-not-allowed disabled:opacity-50"
                    >
                        {logExportDownloading ? "Preparing…" : "Download"}
                    </button>
                </div>
            </section>
        </div>
    {/if}

    {#if passwordDialogOpen}
        <div class="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-4">
            <form
                class="w-full max-w-md space-y-4 rounded-[3px] border border-outline bg-surface-raised p-5 shadow-card"
                onsubmit={(event) => {
                    event.preventDefault();
                    void verifyCommandPassword();
                }}
            >
                <h2 class="font-semibold text-on-surface">Confirm your password</h2>
                <p class="text-sm text-on-surface-muted">
                    Enter your RunWisp account password to reveal execution commands or remove a credential. Access
                    remains unlocked for one minute.
                </p>
                <input
                    type="password"
                    autocomplete="current-password"
                    bind:value={passwordValue}
                    disabled={passwordBusy}
                    class="w-full rounded-[3px] border border-outline bg-surface px-3 py-2 text-sm text-on-surface"
                    placeholder="Account password"
                />
                {#if passwordError}
                    <p role="alert" class="text-sm text-danger">{passwordError}</p>
                {/if}
                <div class="flex justify-end gap-2">
                    <button
                        type="button"
                        onclick={() => {
                            passwordDialogOpen = false;
                            passwordValue = "";
                            pendingCommandAction = null;
                            pendingCredentialId = null;
                            pendingEditExecution = null;
                        }}
                        disabled={passwordBusy}
                        class="rounded-[3px] border border-outline px-3 py-2 text-sm text-on-surface"
                    >
                        Cancel
                    </button>
                    <button
                        type="submit"
                        disabled={passwordBusy || !passwordValue}
                        class="rounded-[3px] bg-primary px-3 py-2 text-sm font-medium text-on-primary disabled:opacity-50"
                    >
                        {passwordBusy ? "Verifying…" : "Verify"}
                    </button>
                </div>
            </form>
        </div>
    {/if}
</div>
