<!-- SPDX-FileCopyrightText: PoppyCake, s.r.o. -->
<!-- SPDX-License-Identifier: GPL-3.0-or-later -->

<script lang="ts">
    import OverviewHero from "./OverviewHero.svelte";
    import SystemResourcesPanel from "./SystemResourcesPanel.svelte";
    import OverviewSidePanels from "./OverviewSidePanels.svelte";
    import RecentActivityPanel from "./RecentActivityPanel.svelte";
    import TaskOverviewList from "./TaskOverviewList.svelte";
    import {
        buildTaskOverviews,
        countTaskOverviews,
        filterTaskOverviews,
        inTaskGroup,
        listTaskGroups,
        sortRunsByStartDesc,
        type OverviewTaskFilter,
        type OverviewTaskSortKey,
    } from "./overview.js";
    import { instanceCountResolver } from "$lib/utils/task";
    import { TickingNow, PageContainer, Card } from "@runwisp/ui";
    import type { DaemonStats, RunMotion } from "@runwisp/ui";
    import type { Run, RunActivity, Task } from "@runwisp/common";
    import { systemStore } from "$lib/stores";
    import type { WorkerOverviewData } from "./worker-overview";

    const TASK_FILTERS: { value: OverviewTaskFilter; label: string }[] = [
        { value: "all", label: "All" },
        { value: "attention", label: "Attention" },
        { value: "running", label: "Running" },
        { value: "scheduled", label: "Scheduled" },
        { value: "manual", label: "Manual" },
    ];

    // Scheduling-owned filters (scheduled/manual) only make sense when the
    // local scheduler computes next-run times. In station mode the station owns
    // scheduling, so those are cleanly omitted rather than shown empty.
    const SCHEDULING_FILTERS = new Set<OverviewTaskFilter>(["scheduled", "manual"]);

    const SORT_OPTIONS: { value: OverviewTaskSortKey; label: string }[] = [
        { value: "attention", label: "Priority first" },
        { value: "last_activity", label: "Last activity" },
        { value: "next_run", label: "Next run" },
        { value: "name", label: "Name" },
    ];

    const RECENT_ACTIVITY_LIMIT = 4;

    let {
        stats,
        recentRuns,
        runningRuns,
        totalRuns,
        activity,
        tasks,
        group,
        onGroupChange,
        onViewAllRuns,
        onTaskClick,
        onRunClick,
        workerOverview,
        onWorkerRunClick,
        motion,
    }: {
        stats: DaemonStats;
        recentRuns: Run[];
        runningRuns: Run[];
        totalRuns: number;
        /** Runs per hour over the last day, for the activity chart. */
        activity: RunActivity | undefined;
        tasks: Task[];
        /** The group picked in the task list (`?group=`), if any. */
        group: string | undefined;
        onGroupChange: (group: string | undefined) => void;
        onViewAllRuns: () => void;
        onTaskClick: (taskName: string) => void;
        onRunClick: (taskName: string, runId: string) => void;
        workerOverview: WorkerOverviewData;
        onWorkerRunClick: (workerId: string, runId: string) => void;
        // Runs that finished live moments ago; they animate in.
        motion: RunMotion;
    } = $props();

    const schedulingActive = $derived(systemStore.schedulingActive);

    let searchQuery = $state("");
    let taskFilter = $state<OverviewTaskFilter>("all");
    let sortBy = $state<OverviewTaskSortKey>("attention");

    // When the local scheduler is inactive, scheduling-owned controls are
    // hidden. Reset any selection that points at one so the view stays
    // coherent if schedulingActive flips false after first /api/daemon.
    $effect(() => {
        if (schedulingActive) return;
        if (SCHEDULING_FILTERS.has(taskFilter)) taskFilter = "all";
        if (sortBy === "next_run") sortBy = "attention";
    });

    let taskFilters = $derived(
        schedulingActive
            ? TASK_FILTERS
            : TASK_FILTERS.filter((filter) => !SCHEDULING_FILTERS.has(filter.value)),
    );
    let sortOptions = $derived(
        schedulingActive
            ? SORT_OPTIONS
            : SORT_OPTIONS.filter((option) => option.value !== "next_run"),
    );

    // Tick every 30s so relative-time labels ("in 2 hours") stay current
    // while the page sits open.
    const ticker = new TickingNow();
    $effect(() => ticker.start());

    let getInstanceCount = $derived(instanceCountResolver(tasks));
    let taskOverviews = $derived(buildTaskOverviews(tasks, recentRuns, runningRuns));
    let taskGroups = $derived(listTaskGroups(taskOverviews));
    // A group that no longer exists (renamed, then reloaded) shows everything.
    let selectedGroup = $derived(taskGroups.some((g) => g.name === group) ? group : undefined);
    // The group narrows the list and its tab counts; the panels above stay
    // global, so a failure in another group is still on screen.
    let groupOverviews = $derived(inTaskGroup(taskOverviews, selectedGroup));
    let taskCounts = $derived(countTaskOverviews(groupOverviews));
    let filteredTasks = $derived(
        filterTaskOverviews(groupOverviews, searchQuery, taskFilter, sortBy),
    );
    let attentionTasks = $derived(
        filterTaskOverviews(taskOverviews, "", "attention", "attention").slice(0, 10),
    );
    let runningNow = $derived(sortRunsByStartDesc(runningRuns).slice(0, 10));
    let upcomingTasks = $derived(
        schedulingActive
            ? filterTaskOverviews(taskOverviews, "", "scheduled", "next_run").slice(0, 10)
            : [],
    );
    // Recent activity is for finished work; running runs have their own
    // "Running now" pane. Pending runs are excluded too: a scheduled run is
    // pending for an instant, and listing it would make rows jump in and out.
    let completedRuns = $derived(
        sortRunsByStartDesc(recentRuns.filter((run: Run) => run.status === "ended")),
    );
    let recentActivity = $derived(completedRuns.slice(0, RECENT_ACTIVITY_LIMIT));
    const workerSort = (
        a: { controllerName: string; controllerId: string },
        b: { controllerName: string; controllerId: string },
    ) =>
        a.controllerName.localeCompare(b.controllerName) ||
        a.controllerId.localeCompare(b.controllerId);
    let workerRunning = $derived(
        workerOverview.runs
            .filter((run) => ["dispatched", "accepted", "running"].includes(run.status))
            .sort(workerSort)
            .slice(0, Math.max(0, 10 - runningNow.length)),
    );
    let workerAttention = $derived(
        workerOverview.runs
            .filter((run) =>
                ["failed", "interrupted", "rejected", "timed_out"].includes(run.status),
            )
            .sort(workerSort)
            .slice(0, Math.max(0, 10 - attentionTasks.length)),
    );
    let workerRecent = $derived(
        workerOverview.runs
            .filter((run) =>
                [
                    "succeeded",
                    "failed",
                    "cancelled",
                    "timed_out",
                    "interrupted",
                    "rejected",
                ].includes(run.status),
            )
            .sort(
                (a, b) =>
                    workerSort(a, b) ||
                    (b.finishedAt ?? b.dispatchedAt).localeCompare(a.finishedAt ?? a.dispatchedAt),
            )
            .slice(0, 10),
    );
    let workerUpcoming = $derived(
        workerOverview.schedules
            .slice()
            .sort((a, b) => workerSort(a, b) || a.nextRunAt.localeCompare(b.nextRunAt))
            .slice(0, Math.max(0, 10 - upcomingTasks.length)),
    );
    const workerFinishedInLastSevenHours = $derived(
        workerOverview.runs.filter(
            (run) =>
                run.finishedAt &&
                new Date(run.finishedAt).getTime() >= ticker.now.getTime() - 7 * 60 * 60 * 1000,
        ),
    );
    let workerSucceededSevenHours = $derived(
        workerFinishedInLastSevenHours.filter((run) => run.status === "succeeded").length,
    );
    let workerFailedSevenHours = $derived(
        workerFinishedInLastSevenHours.filter((run) =>
            ["failed", "timed_out", "interrupted", "rejected"].includes(run.status),
        ).length,
    );

    // The local activity endpoint only knows local runs. Fold completed Worker
    // executions into the same hourly buckets so the graph, legend and success
    // ring all represent both execution sources.
    let combinedActivity = $derived.by<RunActivity | undefined>(() => {
        if (!activity) return undefined;

        const since = new Date(activity.since).getTime();
        const buckets = (activity.buckets ?? []).map((bucket) => ({ ...bucket }));
        for (const run of workerOverview.runs) {
            if (!run.finishedAt) continue;
            const finishedAt = new Date(run.finishedAt).getTime();
            const bucketIndex = Math.floor((finishedAt - since) / 3_600_000);
            if (!Number.isFinite(finishedAt) || bucketIndex < 0 || bucketIndex >= buckets.length) {
                continue;
            }

            const bucket = buckets[bucketIndex];
            if (!bucket) continue;
            if (run.status === "succeeded") bucket.succeeded += 1;
            else if (["failed", "timed_out", "interrupted", "rejected"].includes(run.status)) {
                bucket.failed += 1;
            } else {
                bucket.other += 1;
            }
        }

        return { ...activity, buckets };
    });
</script>

<PageContainer variant="wide" class="space-y-5">
    <!-- A 2×2 grid: the runs card beside resources, the triage lists beside
         recent activity, so each row's cards share a top and a bottom. Each
         cell is a one-track grid so the card inside stretches to the row, and
         a single-card cell casts that card's lift, so no card's shadow falls on
         its neighbour (the triage lists cast their own). -->
    <div class="grid grid-cols-1 gap-5 *:grid xl:grid-cols-[minmax(0,1fr)_320px]">
        <div class="lift relative rounded-[3px]">
            <OverviewHero
                tasks={taskOverviews}
                {totalRuns}
                activity={combinedActivity}
                workerSucceededCount={workerSucceededSevenHours}
                workerFailedCount={workerFailedSevenHours}
            />
        </div>

        <div class="xl:col-start-1 xl:row-start-2">
            <OverviewSidePanels
                {attentionTasks}
                {runningNow}
                {upcomingTasks}
                now={ticker.now}
                {onTaskClick}
                {onRunClick}
                {workerAttention}
                {workerRunning}
                {workerUpcoming}
                {onWorkerRunClick}
                {getInstanceCount}
            />
        </div>

        <div class="lift relative rounded-[3px] xl:col-start-2 xl:row-start-1">
            <SystemResourcesPanel {stats} metricsHistory={systemStore.metricsHistory} />
        </div>

        <div class="lift relative rounded-[3px] xl:col-start-2 xl:row-start-2">
            <RecentActivityPanel
                {recentActivity}
                {workerRecent}
                {onWorkerRunClick}
                now={ticker.now}
                {onRunClick}
                {onViewAllRuns}
                {getInstanceCount}
                {motion}
            />
        </div>
    </div>

    <Card padding="lg">
        <TaskOverviewList
            {taskOverviews}
            {filteredTasks}
            now={ticker.now}
            bind:searchQuery
            bind:taskFilter
            bind:sortBy
            {taskCounts}
            {taskGroups}
            {selectedGroup}
            {onGroupChange}
            filterOptions={taskFilters}
            {sortOptions}
            {schedulingActive}
            {onTaskClick}
        />
    </Card>
</PageContainer>
