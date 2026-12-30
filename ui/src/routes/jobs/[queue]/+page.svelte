<script lang="ts">
	import { untrack } from 'svelte';
	import { resolve } from '$app/paths';
	import { page } from '$app/state';
	import { getRegistryName } from '#lib/config.svelte.js';
	import {
		PAGE,
		fetchJobs,
		fetchFailedJobs,
		retryJob,
		deleteJob,
		JOB_QUEUES,
		type JobEntry,
		type FailedJobEntry,
		type FailedJobsResponse,
		type FetchResult,
		type JobsResponse
	} from '#lib/api.js';
	import { confirmation, notice, type Failure } from '#lib/feedback.svelte.js';
	import { matchesFilter, plural } from '#lib/utils.js';
	import Breadcrumb from '#lib/components/Breadcrumb.svelte';
	import Card from '#lib/components/Card.svelte';
	import FilterBox from '#lib/components/FilterBox.svelte';
	import LoadingState from '#lib/components/LoadingState.svelte';
	import ErrorState from '#lib/components/ErrorState.svelte';
	import Time from '#lib/components/Time.svelte';
	import type { JobLists, JobsParams } from './+page';

	let { data }: { data: JobsParams } = $props();

	const queue = $derived(data.queue);

	let pending: JobEntry[] = $state([]);
	let pendingNext: string | undefined = $state(undefined);
	let failed: FailedJobEntry[] = $state([]);
	let failedNext: string | undefined = $state(undefined);

	let loading = $state(false);
	// Only on the first load, which renders before its data arrives.
	let firstLoading = $state(false);
	let error: string | null = $state(null);
	let actionError: Failure | null = $state(null);

	let loadToken = 0;
	let pendingMore = $state(false);
	let failedMore = $state(false);

	let busyKey: string | null = $state(null);
	// Every delete control stays hidden until the user asks to select.
	let selecting = $state(false);
	let selected: Set<string> = $state(new Set());

	const filter = $derived(page.url.searchParams.get('q') ?? '');
	const matches = (job: JobEntry | FailedJobEntry) =>
		matchesFilter(filter, job.kind, job.lock_key, 'last_error' in job ? job.last_error : undefined);
	const shownPending = $derived(pending.filter(matches));
	const shownFailed = $derived(failed.filter(matches));
	const queued = $derived([
		...failed.map((job) => ({ job, state: 'failed' as const })),
		...pending.map((job) => ({ job, state: 'pending' as const }))
	]);
	// Only what is on screen: a job ticked and then filtered out is left alone.
	const chosen = $derived(queued.filter(({ job }) => selected.has(job.storage_key) && matches(job)));
	// The registry pages a queue without searching it, so the filter reads what
	// is loaded and says so while there is more.
	const result = $derived(
		`${plural(shownPending.length + shownFailed.length, 'job')} found` +
			(pendingNext || failedNext ? ` in the ${pending.length + failed.length} loaded` : '')
	);

	// A failed first page leaves nothing to show; a failed next page keeps the list.
	async function loadPending(reset: boolean, fetched?: FetchResult<JobsResponse>) {
		const token = loadToken;
		const result = fetched ?? (await fetchJobs(queue, reset ? Math.max(pending.length, PAGE) : PAGE, reset ? undefined : pendingNext));
		if (token !== loadToken) return;
		if (result.error && reset) {
			error = result.error;
		} else if (result.error) {
			actionError = { title: 'Could not load more waiting jobs.', error: result.error };
		} else if (result.data) {
			pending = reset ? result.data.jobs : [...pending, ...result.data.jobs];
			pendingNext = result.data.next;
		}
	}

	async function loadFailed(reset: boolean, fetched?: FetchResult<FailedJobsResponse>) {
		const token = loadToken;
		const result = fetched ?? (await fetchFailedJobs(queue, reset ? Math.max(failed.length, PAGE) : PAGE, reset ? undefined : failedNext));
		if (token !== loadToken) return;
		if (result.error && reset) {
			error = result.error;
		} else if (result.error) {
			actionError = { title: 'Could not load more failed jobs.', error: result.error };
		} else if (result.data) {
			failed = reset ? result.data.failed : [...failed, ...result.data.failed];
			failedNext = result.data.next;
		}
	}

	// Refreshes in place, keeping as many rows as are loaded: the lists stay on
	// screen until the new ones arrive.
	async function refresh() {
		loadToken += 1;
		loading = true;
		error = null;
		selected = new Set();
		await Promise.all([loadPending(true), loadFailed(true)]);
		loading = false;
	}

	// The route's load fetched the queue the URL names.
	$effect.pre(() => {
		const { lists } = data;
		untrack(() => {
			const token = ++loadToken;
			error = null;
			actionError = null;
			selecting = false;
			selected = new Set();
			if (lists instanceof Promise) {
				firstLoading = true;
				lists.then((resolved) => {
					if (token === loadToken) show(resolved);
				});
			} else {
				show(lists);
			}
		});
	});

	function show(lists: JobLists) {
		firstLoading = false;
		loadPending(true, lists.pending);
		loadFailed(true, lists.failed);
	}

	async function retry(job: FailedJobEntry) {
		busyKey = job.storage_key;
		actionError = null;
		const err = await retryJob(queue, job.storage_key);
		busyKey = null;
		if (err) {
			actionError = { title: 'The job was not queued again.', error: err };
		} else {
			notice.text = `Queued again: ${job.kind} ${job.lock_key}`;
		}
		await refresh();
	}

	function toggle(key: string) {
		const next = new Set(selected);
		if (!next.delete(key)) next.add(key);
		selected = next;
	}

	function askDelete() {
		const jobs = chosen;
		let left = jobs;
		confirmation.current = {
			title: `Delete ${plural(jobs.length, 'job')} from the ${queue} queue?`,
			removes: jobs.map(({ job }) => `${job.lock_key}, whose work will not happen`),
			keeps: ['The images the jobs are about'],
			action: `Delete ${plural(jobs.length, 'job')}`,
			done: `${plural(jobs.length, 'job')} deleted.`,
			run: async () => {
				for (let pass = 0; ; pass++) {
					const errors = await Promise.all(
						left.map(({ job, state }) => deleteJob(queue, state, job.storage_key))
					);
					await refresh();
					// Each attempt stores a job again under a new key, so one not found is
					// done or has moved: it is looked up by its id, and counts as deleted
					// only once a complete list does not hold it.
					const complete = pendingNext === undefined && failedNext === undefined;
					left = left.flatMap((entry, i) => {
						const found = queued.find(({ job }) => job.id === entry.job.id);
						return found ? [found] : errors[i] === null || complete ? [] : [entry];
					});
					if (left.length === 0) return null;
					const error = errors.find((error) => error !== null && !error.startsWith('HTTP 404'));
					if (error) return { title: `${plural(left.length, 'job')} could not be deleted.`, error };
					if (pass > 0) return { title: `${plural(left.length, 'job')} ran meanwhile and may still be in the queue.` };
				}
			}
		};
	}

	async function loadMorePending() {
		pendingMore = true;
		await loadPending(false);
		pendingMore = false;
	}

	async function loadMoreFailed() {
		failedMore = true;
		await loadFailed(false);
		failedMore = false;
	}
</script>

{#snippet checkbox(job: { storage_key: string; lock_key: string })}
	{#if selecting}
		<td class="col-select">
			<label>
				<input
					type="checkbox"
					aria-label={`Select the job ${job.lock_key}`}
					checked={selected.has(job.storage_key)}
					onchange={() => toggle(job.storage_key)}
				/>
			</label>
		</td>
	{/if}
{/snippet}

<svelte:head>
	<title>{getRegistryName()} &gt; Jobs &gt; {queue}</title>
</svelte:head>

<Breadcrumb items={[{ label: queue }]} />

<h1>Jobs</h1>
<p class="lede">Work the registry does in the background. Failed jobs wait here until you retry or delete them.</p>

<div class="toolbar">
	<nav class="view-toggle" aria-label="Job queue">
		{#each JOB_QUEUES as name (name)}
			<a href={resolve('/jobs/[queue]', { queue: name })} aria-current={queue === name ? 'page' : undefined}>{name}</a>
		{/each}
	</nav>
	<div class="actions">
		{#if selecting}
			<button type="button" class="danger" disabled={chosen.length === 0} onclick={askDelete}>
				Delete selected ({chosen.length})
			</button>
		{/if}
		{#if selecting || pending.length > 0 || failed.length > 0}
			<button
				type="button"
				class="secondary"
				onclick={() => {
					selecting = !selecting;
					selected = new Set();
				}}
			>
				{selecting ? 'Done' : 'Select to delete'}
			</button>
		{/if}
		<button type="button" class="secondary" onclick={refresh} disabled={loading}>Refresh</button>
	</div>
</div>

{#if actionError}
	<ErrorState title={actionError.title} error={actionError.error} />
{/if}

{#if firstLoading}
	<LoadingState message="Loading jobs" />
{:else if error}
	<ErrorState title="Could not load the jobs." {error} onretry={refresh} />
{:else}
	<FilterBox hint="type, target or error" {result} />

	<Card title="Failed" count={shownFailed.length} variant={failed.length > 0 ? 'warning' : 'default'}>
		{#if shownFailed.length === 0}
			<p class="empty">{failed.length > 0 ? 'No failed job matches the filter.' : 'No failed jobs.'}</p>
		{:else}
			<table>
				<thead>
					<tr>
						{#if selecting}<th class="col-select"></th>{/if}
						<th>Type</th>
						<th>Target</th>
						<th>Last error</th>
						<th class="col-medium">Attempts</th>
						<th class="col-wide">Failed</th>
						<th class="col-actions"></th>
					</tr>
				</thead>
				<tbody>
					{#each shownFailed as job (job.storage_key)}
						<tr>
							{@render checkbox(job)}
							<td class="nowrap">{job.kind}</td>
							<td class="mono">{job.lock_key}</td>
							<td>{job.last_error}</td>
							<td>{job.attempts} of {job.max_attempts}</td>
							<td><Time at={job.failed_at} /></td>
							<td class="col-actions">
								<button class="secondary" onclick={() => retry(job)} disabled={busyKey === job.storage_key}>Retry</button>
							</td>
						</tr>
					{/each}
				</tbody>
			</table>
		{/if}
		{#if failedNext}
			<div class="load-more">
				<button class="secondary" onclick={loadMoreFailed} disabled={loading || failedMore}>Load more</button>
			</div>
		{/if}
	</Card>

	<Card title="Waiting or running" count={shownPending.length}>
		{#if shownPending.length === 0}
			<p class="empty">{pending.length > 0 ? 'No waiting job matches the filter.' : 'No waiting jobs.'}</p>
		{:else}
			<table>
				<thead>
					<tr>
						{#if selecting}<th class="col-select"></th>{/if}
						<th>Type</th>
						<th>Target</th>
						<th class="col-medium">Attempts</th>
						<th class="col-wide">Queued</th>
					</tr>
				</thead>
				<tbody>
					{#each shownPending as job (job.storage_key)}
						<tr>
							{@render checkbox(job)}
							<td class="nowrap">{job.kind}</td>
							<td class="mono">{job.lock_key}</td>
							<td>
								{job.attempts} of {job.max_attempts}
								{#if new Date(job.not_before).getTime() > Date.now()}
									<span class="badge waiting">waiting to retry</span>
								{/if}
							</td>
							<td><Time at={job.created_at} /></td>
						</tr>
					{/each}
				</tbody>
			</table>
		{/if}
		{#if pendingNext}
			<div class="load-more">
				<button class="secondary" onclick={loadMorePending} disabled={loading || pendingMore}>Load more</button>
			</div>
		{/if}
	</Card>
{/if}

<style>
	.toolbar {
		display: flex;
		flex-wrap: wrap;
		justify-content: space-between;
		align-items: center;
		gap: 0.75rem;
		margin-bottom: 1rem;
	}
	.view-toggle {
		text-transform: capitalize;
	}
</style>
