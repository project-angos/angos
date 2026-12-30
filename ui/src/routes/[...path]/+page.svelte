<script lang="ts">
	import { untrack } from 'svelte';
	import { goto, refreshAll } from '$app/navigation';
	import { resolve } from '$app/paths';
	import { page } from '$app/state';
	import { getRegistryName } from '#lib/config.svelte.js';
	import { PAGE, fetchRevision, fetchRevisions, fetchUploads, fetchManifest, fetchNamespaces, fetchReferrers, type FetchResult, type ManifestResult, type NamespacesResponse, type RevisionsResponse, type UploadsResponse, deleteManifest as apiDeleteManifest, cancelUpload as apiCancelUpload, type UploadEntry, type ParentRef, type Manifest, type ManifestEntry, type ReferrerInfo, type RevisionSort } from '#lib/api.js';
	import { confirmation, type Failure } from '#lib/feedback.svelte.js';
	import { buildTreeRows, deleteCascade, descendantNamespaces, describeDelete, imageReference, isDigest, isInteractiveTarget, manifestUrl, plural, shortDigest, withQuery, type NamespaceDescendant, type TreeRowNode } from '#lib/utils.js';
	import LoadingState from '#lib/components/LoadingState.svelte';
	import ErrorState from '#lib/components/ErrorState.svelte';
	import Breadcrumb from '#lib/components/Breadcrumb.svelte';
	import FilterBox from '#lib/components/FilterBox.svelte';
	import ManifestView from '#lib/components/ManifestView.svelte';
	import RepositoryTree from '#lib/components/RepositoryTree.svelte';
	import Card from '#lib/components/Card.svelte';
	import CopyButton from '#lib/components/CopyButton.svelte';
	import SortHeader from '#lib/components/SortHeader.svelte';
	import type { BrowseParams, InitialView } from './+page';

	let { data }: { data: BrowseParams } = $props();

	const isManifestView = $derived(data.reference !== null);
	// The page's name as it is pulled: a tag after a colon, a digest after an at.
	const fullName = $derived(
		data.reference === null ? data.path : imageReference(data.path, data.reference)
	);
	// The path below the owning repository, which is what the breadcrumb splits on.
	const relativePath = $derived(
		data.repository !== null && data.path.length > data.repository.length
			? data.path.slice(data.repository.length + 1)
			: ''
	);

	let rows: TreeRowNode[] = $state([]);
	// The listing the rows were built from; a delete reads what it orphans here.
	let manifests: ManifestEntry[] = $state([]);
	// Namespaces nested under this path, named relative to it. Counts are absent
	// above a repository, where only the repository names are known.
	let children: NamespaceDescendant[] = $state([]);
	let pullThroughCache = $state(false);
	let upstreamUrls: string[] = $state([]);
	let immutableTags = $state(false);
	let immutableTagsExclusions: string[] = $state([]);
	let uploads: UploadEntry[] = $state([]);
	// Every delete control stays hidden until the user asks to select.
	let selecting = $state(false);
	let selectedUploads: Set<string> = $state(new Set());
	let selectedManifests: Set<string> = $state(new Set());
	// Rows unticked out of a cascade: kept, along with what they in turn hold.
	let sparedManifests: Set<string> = $state(new Set());

	let manifest: Manifest | null = $state(null);
	let digest: string | null = $state(null);
	let tags: string[] = $state([]);
	let pushedAt: string | undefined = $state(undefined);
	let referencedBy: ParentRef[] = $state([]);
	let parentTags: Record<string, string[]> = $state({});
	let childReferrers: Map<string, ReferrerInfo[]> = $state(new Map());
	// Where each manifest's referrer listing continues; a manifest absent from
	// the map has none left to load.
	let childReferrersNext: Map<string, string> = $state(new Map());
	let loadingReferrers: string | null = $state(null);

	// Where each paged listing continues, and the rows it holds across pages.
	let namespacesNext: number | undefined = $state(undefined);
	let namespacesTotal = $state(0);
	let manifestsNext: number | undefined = $state(undefined);
	let manifestsTotal = $state(0);
	let uploadsNext: number | undefined = $state(undefined);
	let uploadsTotal = $state(0);
	// The listing whose next page is loading.
	let loadingMore: 'namespaces' | 'manifests' | 'uploads' | null = $state(null);

	// Only on the first load, which renders before its data arrives.
	let loading = $state(false);
	let error: string | null = $state(null);
	// Failures of an action taken on the current view, shown as a banner so the
	// view itself survives; `error` stays reserved for a load that produced no
	// view at all.
	let actionError: Failure | null = $state(null);
	let expanded: Set<string> = $state(new Set());

	// Monotonic token: each load claims the next value, so a slow response from
	// a superseded load is discarded instead of overwriting the current view.
	let loadToken = 0;

	const query = $derived(data.query);
	// The registry may be configured to skip the counts, which the table then drops.
	const counted = $derived(children.some((child) => child.tag_count !== undefined));

	// What the path holds: a prefix has namespaces, a leaf has manifests, and a
	// nested name may have both.
	const summary = $derived(
		[
			...(namespacesTotal > 0 ? [plural(namespacesTotal, 'namespace')] : []),
			...(manifestsTotal > 0 ? [plural(manifestsTotal, 'manifest')] : [])
		].join(' and ')
	);

	const hint = $derived(
		[...(children.length > 0 ? ['namespace name'] : []), ...(rows.length > 0 ? ['tag or digest'] : [])].join(', ')
	);

	/** The page sorted by a manifest column, the other way when it already is. */
	const sortHref = (sort: RevisionSort) =>
		withQuery(page.url, {
			sort: sort === 'tag' ? '' : sort,
			order: sort === query.sort && query.order === 'asc' ? 'desc' : ''
		});

	function toggleExpand(digest: string, event: MouseEvent) {
		event.stopPropagation();
		const next = new Set(expanded);
		if (!next.delete(digest)) next.add(digest);
		expanded = next;
	}

	function stopSelecting() {
		selecting = false;
		clearSelection();
	}

	function clearSelection() {
		selectedUploads = new Set();
		selectedManifests = new Set();
		sparedManifests = new Set();
	}

	// A navigation: the route's load already fetched the new view, which
	// replaces the old one whole; the first load's arrives after it renders.
	let shownPath = '';
	$effect.pre(() => {
		const { view, path } = data;
		untrack(() => {
			const token = ++loadToken;
			actionError = null;
			// Sorting and filtering stay on the page, and in select mode.
			if (path !== shownPath) stopSelecting();
			shownPath = path;
			if (view instanceof Promise) {
				loading = true;
				view.then((resolved) => {
					if (token === loadToken) show(resolved);
				});
			} else {
				show(view);
			}
		});
	});

	function show(view: InitialView) {
		loading = false;
		if (view.kind === 'manifest') {
			tags = [];
			pushedAt = undefined;
			referencedBy = [];
			parentTags = {};
			childReferrers = new Map();
			childReferrersNext = new Map();
			applyManifest(view.manifest, view.revision);
		} else {
			pullThroughCache = false;
			immutableTags = false;
			applyBrowse(view.revisions, view.uploads, view.namespaces, true);
		}
	}

	// Refreshes the manifests and uploads in place, keeping as many rows as are
	// loaded. The namespace listing, by far the most expensive call, is one a
	// delete here leaves unaffected.
	async function refreshRows() {
		const token = ++loadToken;
		const n = (loaded: number) => Math.max(loaded, PAGE);
		const [revisionsResult, uploadsResult] = await Promise.all([
			fetchRevisions(data.path, query.sort, query.order, query.filter, 0, n(rows.length)),
			fetchUploads(data.path, 0, n(uploads.length))
		]);
		if (token !== loadToken) return;
		applyBrowse(revisionsResult, uploadsResult, null, false);
	}

	function applyBrowse(
		revisionsResult: FetchResult<RevisionsResponse>,
		uploadsResult: FetchResult<UploadsResponse>,
		namespacesResult: FetchResult<NamespacesResponse> | null,
		relist: boolean
	) {
		error = revisionsResult.error;
		if (revisionsResult.data) {
			manifests = revisionsResult.data.manifests;
			rows = buildTreeRows(manifests);
			manifestsNext = revisionsResult.data.next;
			manifestsTotal = revisionsResult.data.total;
			revealMatches();
		}
		uploads = uploadsResult.data?.uploads ?? [];
		uploadsNext = uploadsResult.data?.next;
		uploadsTotal = uploadsResult.data?.total ?? 0;
		if (uploadsResult.error) {
			actionError = { title: 'Could not load the uploads.', error: uploadsResult.error };
		}
		if (relist) {
			children = descendantNamespaces(
				namespacesResult
					? (namespacesResult.data?.namespaces ?? [])
					: data.repositoryNames.filter((name) => name.includes(query.filter.toLowerCase())).map((name) => ({ name })),
				data.path
			);
			namespacesNext = namespacesResult?.data?.next;
			namespacesTotal = namespacesResult?.data?.total ?? children.length;
		}
		if (namespacesResult?.data) {
			pullThroughCache = namespacesResult.data.pull_through_cache;
			upstreamUrls = namespacesResult.data.upstream_urls;
			immutableTags = namespacesResult.data.immutable_tags;
			immutableTagsExclusions = namespacesResult.data.immutable_tags_exclusions;
		}
		clearSelection();
		loadingMore = null;
	}

	// A filter naming a digest inside a manifest opens it, or its row would show
	// no reason for being there.
	function revealMatches() {
		const hash = query.filter.toLowerCase().split(':').at(-1) ?? '';
		if (hash.length < 4) return;
		const holds = (row: TreeRowNode): boolean =>
			row.children.some((child) => child.digest.split(':')[1]?.startsWith(hash) || holds(child));
		const matching = (nodes: TreeRowNode[]): string[] =>
			nodes.filter(holds).flatMap((row) => [row.digest, ...matching(row.children)]);
		expanded = new Set([...expanded, ...matching(rows)]);
	}

	// Appends a listing's next page, unless a newer load replaced the view
	// meanwhile.
	async function loadMore<T>(
		listing: 'namespaces' | 'manifests' | 'uploads',
		fetchPage: () => Promise<FetchResult<T>>,
		append: (page: T) => void
	) {
		const token = loadToken;
		loadingMore = listing;
		const result = await fetchPage();
		if (loadingMore === listing) loadingMore = null;
		if (token !== loadToken) return;
		if (result.data) {
			append(result.data);
		} else {
			actionError = { title: `Could not load more ${listing}.`, error: result.error ?? '' };
		}
	}

	function loadMoreNamespaces() {
		if (namespacesNext === undefined || data.repository === null) return;
		const repository = data.repository;
		const offset = namespacesNext;
		loadMore(
			'namespaces',
			() => fetchNamespaces(repository, data.path, query.names, query.filter, offset, PAGE),
			(page) => {
				// A namespace pushed meanwhile shifts the pages, and a second click refetches one.
				const loaded = new Set(children.map((child) => child.path));
				children = [...children, ...descendantNamespaces(page.namespaces, data.path).filter((child) => !loaded.has(child.path))];
				namespacesNext = page.next;
				namespacesTotal = page.total;
			}
		);
	}

	function loadMoreManifests() {
		if (manifestsNext === undefined) return;
		const offset = manifestsNext;
		loadMore(
			'manifests',
			() => fetchRevisions(data.path, query.sort, query.order, query.filter, offset, PAGE),
			(page) => {
				// A platform manifest two indexes hold arrives with each; one copy stays.
				const loaded = new Set(manifests.map((m) => m.digest));
				manifests = [...manifests, ...page.manifests.filter((m) => !loaded.has(m.digest))];
				rows = buildTreeRows(manifests);
				manifestsNext = page.next;
				manifestsTotal = page.total;
				revealMatches();
			}
		);
	}

	function loadMoreUploads() {
		if (uploadsNext === undefined) return;
		const offset = uploadsNext;
		loadMore(
			'uploads',
			() => fetchUploads(data.path, offset, PAGE),
			(page) => {
				const loaded = new Set(uploads.map((upload) => upload.uuid));
				uploads = [...uploads, ...page.uploads.filter((upload) => !loaded.has(upload.uuid))];
				uploadsNext = page.next;
				uploadsTotal = page.total;
			}
		);
	}

	async function loadManifest(namespace: string, reference: string) {
		const token = ++loadToken;
		const result = await fetchManifest(namespace, reference);
		if (token !== loadToken) return;
		const revisionsResult = result.digest ? await fetchRevision(namespace, result.digest) : null;
		if (token !== loadToken) return;
		applyManifest(result, revisionsResult);
	}

	function applyManifest(result: ManifestResult, revisionsResult: FetchResult<RevisionsResponse> | null) {
		error = result.error;
		if (result.error) return;

		manifest = result.manifest;
		digest = result.digest;

		if (digest && revisionsResult?.data) {
			manifests = revisionsResult.data.manifests;
			const entry = manifests.find(m => m.digest === digest);
			if (entry) {
				tags = entry.tags;
				pushedAt = entry.pushed_at;
				referencedBy = entry.parents ?? [];
			}
			parentTags = revisionsResult.data.parent_tags ?? {};
			const newChildReferrers = new Map<string, ReferrerInfo[]>();
			const newChildReferrersNext = new Map<string, string>();
			for (const m of manifests) {
				if (m.referrers && m.referrers.length > 0) {
					newChildReferrers.set(m.digest, m.referrers);
				}
				if (m.referrers_next) {
					newChildReferrersNext.set(m.digest, m.referrers_next);
				}
			}
			childReferrers = newChildReferrers;
			childReferrersNext = newChildReferrersNext;
		}
	}

	// Append the next page of a manifest's referrers, keeping the cursor the
	// server hands back so the control disappears once the listing is exhausted.
	async function loadMoreReferrers(childDigest: string) {
		const last = childReferrersNext.get(childDigest);
		if (!last) return;

		loadingReferrers = childDigest;
		actionError = null;
		const result = await fetchReferrers(data.path, childDigest, last);
		loadingReferrers = null;
		if (result.error || !result.data) {
			actionError = { title: 'Could not load more attachments.', error: result.error ?? '' };
			return;
		}

		const merged = new Map(childReferrers);
		merged.set(childDigest, [...(merged.get(childDigest) ?? []), ...result.data.referrers]);
		childReferrers = merged;

		const cursors = new Map(childReferrersNext);
		if (result.data.next) {
			cursors.set(childDigest, result.data.next);
		} else {
			cursors.delete(childDigest);
		}
		childReferrersNext = cursors;
	}

	// What the current selection would take along: shown ticked on the rows
	// themselves, so an index's children read as going with it while a child
	// another index still names visibly stays.
	const impliedDeletes = $derived.by(() => {
		if (selectedManifests.size === 0) return new Set<string>();
		const cascade = deleteCascade(manifests, [...selectedManifests], sparedManifests);
		return new Set([...cascade.platforms, ...cascade.referrers]);
	});

	// One checkbox, three meanings: a row the cascade holds is spared or taken
	// back, anything else is picked or dropped from the selection itself.
	function toggleManifestSelection(digest: string) {
		if (sparedManifests.has(digest) || impliedDeletes.has(digest)) {
			const spared = new Set(sparedManifests);
			if (!spared.delete(digest)) spared.add(digest);
			sparedManifests = spared;
			return;
		}
		const selected = new Set(selectedManifests);
		if (!selected.delete(digest)) selected.add(digest);
		selectedManifests = selected;
	}

	/** Runs one delete per target. One already gone counts as done, so a retry finishes the rest. */
	async function deleteEach(targets: string[], remove: (target: string) => Promise<string | null>) {
		const errors = await Promise.all(targets.map(remove));
		const failed = errors.map((error) => error !== null && !error.startsWith('HTTP 404'));
		return {
			gone: targets.filter((_, i) => !failed[i]),
			error: errors.find((_, i) => failed[i]) ?? null
		};
	}

	const partial = (gone: number, total: number, noun: string, error: string): Failure => ({
		title:
			gone === 0
				? 'Nothing was deleted.'
				: `${gone} of ${plural(total, noun)} ${gone === 1 ? 'was' : 'were'} deleted, ${total - gone} not.`,
		error
	});

	// Deletes `digests` and what their going orphans, the roots first so a
	// child is only ever removed once nothing names it. One request each: the
	// registry has no bulk delete, and deleting stays per manifest there.
	async function deleteWithCascade(digests: string[], spared: Set<string>): Promise<Failure | null> {
		const remove = (digest: string) => apiDeleteManifest(data.path, digest);
		const roots = await deleteEach(digests, remove);
		const cascade = deleteCascade(manifests, roots.gone, spared);
		const extra = [...cascade.platforms, ...cascade.referrers];
		const orphans = await deleteEach(extra, remove);
		const gone = new Set([...roots.gone, ...orphans.gone]);
		// Rows that went are dropped at once; the refresh reconciles the rest.
		rows = rows.filter((row) => !gone.has(row.digest));
		selectedManifests = new Set([...selectedManifests].filter((digest) => !gone.has(digest)));
		const error = roots.error ?? orphans.error;
		return error ? partial(gone.size, digests.length + extra.length, 'manifest', error) : null;
	}

	function askDeleteTag(tag: string) {
		confirmation.current = {
			title: `Delete the tag ${tag}?`,
			removes: [`The tag ${tag} of ${data.path}`],
			keeps: ['The image it points to, unless a retention rule of this registry removes it later'],
			action: 'Delete the tag',
			done: `The tag ${tag} was deleted.`,
			run: async () => {
				const { error } = await deleteEach([tag], (tag) => apiDeleteManifest(data.path, tag));
				if (error) return { title: 'The tag was not deleted.', error };
				if (data.reference === null) {
					// Dropped from its row at once; the refresh reconciles the rest.
					rows = rows.map((row) =>
						row.tags.includes(tag) ? { ...row, tags: row.tags.filter((other) => other !== tag) } : row
					);
					refreshRows();
				} else if (data.reference !== tag) {
					loadManifest(data.path, data.reference);
				} else {
					// The page was opened by the tag that went: its digest still resolves.
					await goto(digest ? manifestUrl(data.path, digest) : resolve(data.path));
				}
				return null;
			}
		};
	}

	function askDeleteManifest() {
		if (!digest) return;
		const target = digest;
		confirmation.current = {
			title: `Delete ${data.path}@${shortDigest(target)}?`,
			...describeDelete(manifests, [target]),
			action: 'Delete the manifest',
			done: `The manifest ${shortDigest(target)} was deleted.`,
			run: async () => {
				const failure = await deleteWithCascade([target], new Set());
				// The page has nothing left to show, so it leaves for the namespace.
				if (!failure) await goto(resolve(data.path));
				return failure;
			}
		};
	}

	function askDeleteSelected() {
		const digests = [...selectedManifests];
		const spared = new Set(sparedManifests);
		const count = digests.length + impliedDeletes.size;
		confirmation.current = {
			title: `Delete ${plural(count, 'manifest')} from ${data.path}?`,
			...describeDelete(manifests, digests, spared),
			action: `Delete ${plural(count, 'manifest')}`,
			done: `${plural(count, 'manifest')} deleted.`,
			run: async () => {
				const failure = await deleteWithCascade(digests, spared);
				if (!failure) refreshRows();
				return failure;
			}
		};
	}

	function askCancelUploads() {
		const uuids = [...selectedUploads];
		confirmation.current = {
			title: `Cancel ${plural(uuids.length, 'upload')} to ${data.path}?`,
			removes: [`What ${uuids.length === 1 ? 'this upload has' : 'these uploads have'} sent so far`],
			keeps: ['Every image already pushed'],
			action: `Cancel ${plural(uuids.length, 'upload')}`,
			done: `${plural(uuids.length, 'upload')} cancelled.`,
			run: async () => {
				const { gone, error } = await deleteEach(uuids, (uuid) => apiCancelUpload(data.path, uuid));
				if (error) return partial(gone.length, uuids.length, 'upload', error);
				refreshRows();
				return null;
			}
		};
	}
</script>

<svelte:head>
	<title>{getRegistryName()} &gt; {data.path}{isManifestView ? ` > ${data.reference}` : ''}</title>
</svelte:head>

<Breadcrumb items={[
	...(data.repository === null
		? [{ label: data.path, href: resolve(data.path) }]
		: [
			{ label: data.repository, href: resolve(data.repository) },
			...(relativePath === '' ? [] : [{ label: relativePath, href: resolve(data.path) }])
		]),
	...(isManifestView ? [{ label: data.reference ?? '' }] : [])
]} />

<div class="title" class:digest={data.reference !== null && isDigest(data.reference)}>
	<h1>{data.path}{#if isManifestView}<span class="reference">{fullName.slice(data.path.length)}</span>{/if}</h1>
	<CopyButton text={fullName} label={isManifestView ? 'Copy the reference' : 'Copy the namespace'} />
</div>

{#if actionError}
	<ErrorState title={actionError.title} error={actionError.error} />
{/if}

{#if loading}
	<LoadingState message="Loading" />
{:else if error}
	<ErrorState title="Could not load {fullName}." {error} onretry={refreshAll} />
{:else if data.reference !== null && manifest}
	<ManifestView
		path={data.path}
		reference={data.reference}
		{manifest}
		{digest}
		{tags}
		{pushedAt}
		{referencedBy}
		{parentTags}
		{childReferrers}
		{childReferrersNext}
		{loadingReferrers}
		onloadmorereferrers={loadMoreReferrers}
		ondeletetag={askDeleteTag}
		ondeletemanifest={askDeleteManifest}
	/>
{:else}
	<div class="listing-bar">
		<FilterBox {hint} result="{summary || 'Nothing'} found" />
		{#if selecting || rows.length > 0 || uploads.length > 0}
			<button type="button" class="secondary" onclick={() => (selecting ? stopSelecting() : (selecting = true))}>
				{selecting ? 'Done' : 'Select to delete'}
			</button>
		{/if}
	</div>

	{#if pullThroughCache || immutableTags}
		<div class="config-panel">
			{#if pullThroughCache}
				<div class="config-item">
					<span class="config-label">Copies from</span>
					<span class="config-value">{upstreamUrls.join(', ')}</span>
				</div>
			{/if}
			{#if immutableTags}
				<div class="config-item">
					<span class="config-label">Immutable tags</span>
					<span>
						A tag cannot be moved to another image once pushed{#if immutableTagsExclusions.length > 0}, except tags
							matching {#each immutableTagsExclusions as pattern, i}{i > 0 ? ', ' : ''}<code>{pattern}</code>{/each}{/if}.
					</span>
				</div>
			{/if}
		</div>
	{/if}

	{#if children.length > 0}
		<Card title="Namespaces" count={namespacesTotal}>
			<table>
				<thead>
					<tr>
						<!-- Above every repository the rows are repository names, which the
						     namespace listing does not serve. -->
						{#if data.repository === null}
							<th>Namespace</th>
						{:else}
							<SortHeader
								label="Namespace"
								order={query.names}
								href={withQuery(page.url, { names: query.names === 'asc' ? 'desc' : '' })}
							/>
						{/if}
						{#if counted}
							<th class="col-medium">Tags</th>
							<th class="col-medium">Manifests</th>
							<th class="col-medium">Uploads</th>
						{/if}
					</tr>
				</thead>
				<tbody>
					{#each children as child (child.path)}
						{@const href = resolve(child.path)}
						<tr class="clickable" onclick={(event) => { if (!isInteractiveTarget(event)) goto(href); }}>
							<td><a class="row-link" {href}>{child.label}</a></td>
							{#if counted}
								<td>{child.tag_count}</td>
								<td>{child.manifest_count}</td>
								<td>{child.upload_count}</td>
							{/if}
						</tr>
					{/each}
				</tbody>
			</table>
			{#if namespacesNext !== undefined}
				<div class="load-more">
					<button class="secondary" onclick={loadMoreNamespaces} disabled={loadingMore === 'namespaces'}>Load more</button>
				</div>
			{/if}
		</Card>
	{/if}

	<!-- A pure prefix lists its namespaces alone; the manifest table appears
	     when the path holds manifests or uploads, or nothing at all. -->
	{#if rows.length > 0 || uploads.length > 0}
		<RepositoryTree
			path={data.path}
			{rows}
			{uploads}
			{selecting}
			{selectedUploads}
			{selectedManifests}
			{impliedDeletes}
			{expanded}
			ontoggleexpand={toggleExpand}
			ondeletetag={askDeleteTag}
			ondeleteselected={askDeleteSelected}
			oncanceluploads={askCancelUploads}
			onuploadselectionchange={(selected) => selectedUploads = selected}
			onmanifestselectionchange={(selected) => selectedManifests = selected}
			{toggleManifestSelection}
			sort={query.sort}
			order={query.order}
			{sortHref}
			{manifestsTotal}
			{uploadsTotal}
			moreUploads={uploadsNext !== undefined}
			moreManifests={manifestsNext !== undefined}
			{loadingMore}
			onloadmoreuploads={loadMoreUploads}
			onloadmoremanifests={loadMoreManifests}
		/>
	{:else if children.length === 0}
		<p class="empty">
			{query.filter ? `Nothing here matches “${query.filter}”.` : 'There is nothing here yet. Push an image to this name to fill it.'}
		</p>
	{/if}
{/if}

<style>
	.listing-bar {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		justify-content: space-between;
		gap: 0.75rem;
		margin-bottom: 1rem;
	}
	.title {
		display: flex;
		align-items: center;
		gap: 0.375rem;
		margin-bottom: 1.25rem;
	}
	.title h1 {
		margin: 0;
		min-width: 0;
	}
	/* The reference reads lighter than the name it follows; a digest is long
	   enough that the whole line steps down a size to stay one line. */
	.reference {
		font-weight: 400;
	}
	.title.digest h1 {
		font-size: 1.25rem;
	}
</style>
