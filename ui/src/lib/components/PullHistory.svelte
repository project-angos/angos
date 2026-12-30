<script lang="ts">
	import { onMount } from 'svelte';
	// Aliased: the component's own generated type owns the `PullHistory` name here.
	import { fetchPullHistory, type PullHistory as PullHistoryBody } from '#lib/api.js';
	import { page } from '$app/state';
	import { formatRetention, matchesFilter, plural } from '#lib/utils.js';
	import Card from './Card.svelte';
	import FilterBox from './FilterBox.svelte';
	import LoadingState from './LoadingState.svelte';
	import ErrorState from './ErrorState.svelte';
	import Time from './Time.svelte';

	interface Props {
		namespace: string;
		/** The reference this view was addressed by, which is how pulls are keyed. */
		target: string;
	}

	let { namespace, target }: Props = $props();

	let loading = $state(true);
	let error: string | null = $state(null);
	let history: PullHistoryBody | null = $state(null);
	let loadingMore = $state(false);
	let moreError: string | null = $state(null);

	onMount(load);

	async function load() {
		loading = true;
		error = null;
		const result = await fetchPullHistory(namespace, target);
		loading = false;
		if (result.error) {
			error = result.error;
		} else {
			history = result.data;
		}
	}

	async function loadMore() {
		if (!history?.next) return;
		loadingMore = true;
		const result = await fetchPullHistory(namespace, target, history.next);
		loadingMore = false;
		moreError = result.error;
		if (result.data) {
			history = { ...result.data, entries: [...history.entries, ...result.data.entries] };
		}
	}

	const shown = $derived.by(() => {
		const filter = page.url.searchParams.get('q') ?? '';
		return (
			history?.entries.filter((entry) =>
				matchesFilter(filter, entry.client, entry.client_ip, entry.method)
			) ?? []
		);
	});

	// The retention is only known once the registry has answered, so the label
	// states it from the response rather than from a compiled-in assumption.
	const title = $derived.by(() => {
		if (!history) return 'Pull history';
		const age = history.max_age_secs === undefined ? '' : `, up to ${formatRetention(history.max_age_secs)}`;
		return `Pull history (last ${history.max_pulls} pulls${age})`;
	});
</script>

<Card {title}>
	{#if loading}
		<LoadingState message="Loading pull history" />
	{:else if error}
		<ErrorState title="Could not load the pull history." {error} onretry={load} />
	{:else if history}
		{#if moreError}
			<ErrorState title="Could not load more pulls." error={moreError} onretry={loadMore} />
		{/if}
		{#if history.entries.length > 0}
			<div class="toolbar">
				<FilterBox
					hint="client or IP address"
					result="{plural(shown.length, 'pull')} found{history.next ? ` in the ${history.entries.length} loaded` : ''}"
				/>
			</div>
		{/if}
		<table>
			<thead>
				<tr>
					<th>Client</th>
					<th class="col-medium">IP address</th>
					<th class="col-wide">Pulled</th>
				</tr>
			</thead>
			<tbody>
				{#each shown as entry}
					<tr>
						<td>
							{#if entry.method}
								<span class="badge method {entry.method}">{entry.method}</span>
							{/if}
							{#if entry.method !== 'anonymous'}{entry.client}{/if}
						</td>
						<td>{entry.client_ip ?? 'not recorded'}</td>
						<td><Time at={entry.at} /></td>
					</tr>
				{:else}
					<tr>
						<!-- Not "never pulled": recording is off unless the
						     operator enables it. -->
						<td colspan="3" class="empty">
							{#if history.entries.length > 0}
								No pull matches the filter.
							{:else}
								No pulls recorded. The registry records them only when its
								<code>update_pull_time</code> setting is on.
							{/if}
						</td>
					</tr>
				{/each}
			</tbody>
		</table>
		{#if history.next}
			<div class="load-more">
				<button class="secondary" onclick={loadMore} disabled={loadingMore}>Load more</button>
			</div>
		{/if}
	{/if}
</Card>

<style>
	.toolbar {
		padding: 0.75rem 0.875rem;
		border-bottom: 1px solid var(--border);
	}
	.method {
		margin-right: 0.4rem;
	}

	.method.kubernetes {
		background: var(--chip-blue-bg);
		color: var(--chip-blue-fg);
	}

	.method.oidc {
		background: var(--chip-cyan-bg);
		color: var(--chip-cyan-fg);
	}

	.method.mtls {
		background: var(--chip-green-bg);
		color: var(--chip-green-fg);
	}

	.method.token {
		background: var(--chip-purple-bg);
		color: var(--chip-purple-fg);
	}

	.method.anonymous {
		background: var(--chip-orange-bg);
		color: var(--chip-orange-fg);
	}
</style>
