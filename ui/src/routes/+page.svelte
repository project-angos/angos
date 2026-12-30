<script lang="ts">
	import { untrack } from 'svelte';
	import { goto, refreshAll } from '$app/navigation';
	import { resolve } from '$app/paths';
	import { page } from '$app/state';
	import { getRegistryName } from '#lib/config.svelte.js';
	import { PAGE, fetchRepositories, type FetchResult, type RepositoriesResponse, type RepositoryInfo } from '#lib/api.js';
	import { isInteractiveTarget, plural, withQuery } from '#lib/utils.js';
	import Card from '#lib/components/Card.svelte';
	import LoadingState from '#lib/components/LoadingState.svelte';
	import ErrorState from '#lib/components/ErrorState.svelte';
	import Breadcrumb from '#lib/components/Breadcrumb.svelte';
	import FilterBox from '#lib/components/FilterBox.svelte';
	import SortHeader from '#lib/components/SortHeader.svelte';
	import type { RepositoriesParams } from './+page';

	let { data }: { data: RepositoriesParams } = $props();

	let repositories: RepositoryInfo[] = $state([]);
	let total = $state(0);
	// Only on the first load, which renders before its data arrives.
	let loading = $state(false);
	let error: string | null = $state(null);
	let next: number | undefined = $state(undefined);
	let loadingMore = $state(false);
	let moreError: string | null = $state(null);
	// Monotonic token: a newer listing supersedes a page still in flight.
	let loadToken = 0;

	// The route's load fetched the first page, in the order and filter the URL asks for.
	$effect.pre(() => {
		const result = data.repositories;
		untrack(() => {
			const token = ++loadToken;
			if (result instanceof Promise) {
				loading = true;
				result.then((resolved) => {
					if (token === loadToken) apply(resolved);
				});
			} else {
				apply(result);
			}
		});
	});

	function apply(result: FetchResult<RepositoriesResponse>) {
		loading = false;
		loadingMore = false;
		moreError = null;
		error = result.error;
		if (result.data) {
			repositories = result.data.repositories;
			total = result.data.total;
			next = result.data.next;
		}
	}

	async function loadMore() {
		if (next === undefined) return;
		const token = loadToken;
		loadingMore = true;
		const result = await fetchRepositories(data.order, data.filter, next, PAGE);
		if (token !== loadToken) return;
		loadingMore = false;
		moreError = result.error;
		if (result.data) {
			// A listing that changed since the last page repeats rows already shown.
			const loaded = new Set(repositories.map((repo) => repo.name));
			repositories = [...repositories, ...result.data.repositories.filter((repo) => !loaded.has(repo.name))];
			next = result.data.next;
		}
	}

	const hosted = $derived(repositories.filter((repo) => !repo.pull_through_cache));
	const caches = $derived(repositories.filter((repo) => repo.pull_through_cache));
	const sortHref = $derived(withQuery(page.url, { order: data.order === 'asc' ? 'desc' : '' }));

	// A repository found by what it holds opens on what matched.
	const href = (name: string) =>
		`${resolve(name)}${data.filter ? `?${new URLSearchParams({ q: data.filter })}` : ''}`;
</script>

<!-- Pages mix both kinds, so the last card shown carries the control. -->
{#snippet more()}
	{#if next !== undefined}
		<div class="load-more">
			<button class="secondary" onclick={loadMore} disabled={loadingMore}>Load more</button>
		</div>
	{/if}
{/snippet}

{#snippet table(repos: RepositoryInfo[], upstream: boolean)}
	<table>
		<thead>
			<tr>
				<SortHeader label="Repository" order={data.order} href={sortHref} />
				{#if upstream}<th>Copies from</th>{/if}
				<th class="col-wide">{data.filter ? 'Matching namespaces' : 'Namespaces'}</th>
			</tr>
		</thead>
		<tbody>
			{#each repos as repo (repo.name)}
				<tr class="clickable" onclick={(event) => { if (!isInteractiveTarget(event)) goto(href(repo.name)); }}>
					<td>
						<a class="row-link" href={href(repo.name)}>{repo.name}</a>
						{#if repo.immutable_tags}<span class="badge immutable">tags cannot change</span>{/if}
					</td>
					{#if upstream}<td class="mono">{repo.upstream_urls.join(', ')}</td>{/if}
					<td>{repo.namespace_count}</td>
				</tr>
			{/each}
		</tbody>
	</table>
{/snippet}

<svelte:head>
	<title>{getRegistryName()} &gt; Repositories</title>
</svelte:head>

<Breadcrumb items={[]} />

<h1>Repositories</h1>

{#if loading}
	<LoadingState message="Loading repositories" />
{:else if error}
	<ErrorState title="Could not load the repositories." {error} onretry={refreshAll} />
{:else}
	<FilterBox hint="repository or namespace name" result="{plural(total, 'repository', 'repositories')} found" />
	{#if moreError}
		<ErrorState title="Could not load more repositories." error={moreError} onretry={loadMore} />
	{/if}
	{#if hosted.length > 0}
		<Card title="Hosted here">
			{@render table(hosted, false)}
			{#if caches.length === 0}{@render more()}{/if}
		</Card>
	{/if}
	{#if caches.length > 0}
		<Card title="Copies of other registries (pull-through caches)">
			{@render table(caches, true)}
			{@render more()}
		</Card>
	{/if}
	{#if repositories.length === 0}
		<p class="empty">
			{data.filter ? `No repository matches “${data.filter}”.` : 'There are no repositories yet. Push an image to create one.'}
		</p>
	{/if}
{/if}
