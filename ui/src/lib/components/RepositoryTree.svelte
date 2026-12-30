<script lang="ts">
	import type { RevisionSort, SortOrder, UploadEntry } from '#lib/api.js';
	import { formatSize, type TreeRowNode } from '#lib/utils.js';
	import Card from './Card.svelte';
	import SortHeader from './SortHeader.svelte';
	import Time from './Time.svelte';
	import TreeRow from './TreeRow.svelte';

	interface Props {
		path: string;
		rows: TreeRowNode[];
		uploads: UploadEntry[];
		/** Whether the checkboxes and delete controls show. */
		selecting: boolean;
		selectedUploads: Set<string>;
		selectedManifests: Set<string>;
		/** Digests the selection would delete as orphans, shown ticked. */
		impliedDeletes: Set<string>;
		expanded: Set<string>;
		ontoggleexpand: (digest: string, event: MouseEvent) => void;
		ondeletetag: (tag: string) => void;
		ondeleteselected: () => void;
		oncanceluploads: () => void;
		onuploadselectionchange: (selected: Set<string>) => void;
		onmanifestselectionchange: (selected: Set<string>) => void;
		/** One row's checkbox: picks, drops, spares or takes back. */
		toggleManifestSelection: (digest: string) => void;
		sort: RevisionSort;
		order: SortOrder;
		sortHref: (sort: RevisionSort) => string;
		/** Rows across every page; `rows` and `uploads` hold those loaded. */
		manifestsTotal: number;
		uploadsTotal: number;
		/** Whether a listing holds a page past those loaded. */
		moreUploads: boolean;
		moreManifests: boolean;
		/** The listing whose next page is loading. */
		loadingMore: string | null;
		onloadmoreuploads: () => void;
		onloadmoremanifests: () => void;
	}

	let {
		path,
		rows,
		uploads,
		selecting,
		selectedUploads,
		selectedManifests,
		impliedDeletes,
		expanded,
		ontoggleexpand,
		ondeletetag,
		ondeleteselected,
		oncanceluploads,
		onuploadselectionchange,
		onmanifestselectionchange,
		toggleManifestSelection,
		sort,
		order,
		sortHref,
		manifestsTotal,
		uploadsTotal,
		moreUploads,
		moreManifests,
		loadingMore,
		onloadmoreuploads,
		onloadmoremanifests
	}: Props = $props();

	// Pulls are recorded only when the operator turns that on; without it the
	// column would hold nothing.
	const pulls = $derived(
		rows.some((row) => row.last_pulled_at || row.children.some((child) => child.last_pulled_at))
	);
	const deleting = $derived(selectedManifests.size + impliedDeletes.size);

	// Select-all covers the rows on screen at depth zero; a nested row is
	// picked on its own once its parent is expanded.
	const allManifestsSelected = $derived(
		rows.length > 0 && rows.every((row) => selectedManifests.has(row.digest))
	);

	function toggleAllManifests() {
		onmanifestselectionchange(
			allManifestsSelected ? new Set() : new Set(rows.map((row) => row.digest))
		);
	}

	const allUploadsSelected = $derived(
		uploads.length > 0 && uploads.every((upload) => selectedUploads.has(upload.uuid))
	);

	function toggleUploadSelection(uuid: string) {
		const selected = new Set(selectedUploads);
		if (!selected.delete(uuid)) selected.add(uuid);
		onuploadselectionchange(selected);
	}

	function toggleAllUploads() {
		onuploadselectionchange(
			allUploadsSelected ? new Set() : new Set(uploads.map((upload) => upload.uuid))
		);
	}
</script>

{#if rows.length > 0}
	<Card title="Images and artifacts" count={manifestsTotal}>
		{#snippet headerActions()}
			{#if selecting}
				<button type="button" class="danger" disabled={deleting === 0} onclick={ondeleteselected}>
					Delete selected ({deleting})
				</button>
			{/if}
		{/snippet}
		<table>
			<thead>
				<tr>
					{#if selecting}
						<th class="col-select">
							<label>
								<input
									type="checkbox"
									aria-label="Select all"
									checked={allManifestsSelected}
									onchange={toggleAllManifests}
								/>
							</label>
						</th>
					{/if}
					<SortHeader label="Tag" order={sort === 'tag' ? order : null} href={sortHref('tag')} />
					<SortHeader label="Digest" order={sort === 'digest' ? order : null} href={sortHref('digest')} />
					<th class="col-wide">Pushed</th>
					{#if pulls}<th class="col-wide">Last pulled</th>{/if}
				</tr>
			</thead>
			<tbody>
				{#each rows as node (`${node.kind}:${node.digest}`)}
					<TreeRow
						{path}
						{node}
						depth={0}
						{expanded}
						{pulls}
						{selecting}
						selected={selectedManifests}
						implied={impliedDeletes}
						ontoggleselect={toggleManifestSelection}
						{ontoggleexpand}
						{ondeletetag}
					/>
				{/each}
			</tbody>
		</table>
		{#if moreManifests}
			<div class="load-more">
				<button class="secondary" onclick={onloadmoremanifests} disabled={loadingMore === 'manifests'}>Load more</button>
			</div>
		{/if}
	</Card>
{/if}

{#if uploads.length > 0}
	<Card title="Uploads in progress" count={uploadsTotal}>
		{#snippet headerActions()}
			{#if selecting}
				<button type="button" class="danger" disabled={selectedUploads.size === 0} onclick={oncanceluploads}>
					Cancel selected ({selectedUploads.size})
				</button>
			{/if}
		{/snippet}
		<table>
			<thead>
				<tr>
					{#if selecting}
						<th class="col-select">
							<label>
								<input
									type="checkbox"
									aria-label="Select all uploads"
									checked={allUploadsSelected}
									onchange={toggleAllUploads}
								/>
							</label>
						</th>
					{/if}
					<th>Upload</th>
					<th>Received so far</th>
					<th class="col-wide">Started</th>
				</tr>
			</thead>
			<tbody>
				{#each uploads as upload (upload.uuid)}
					<tr>
						{#if selecting}
							<td class="col-select">
								<label>
									<input
										type="checkbox"
										aria-label={`Select upload ${upload.uuid}`}
										checked={selectedUploads.has(upload.uuid)}
										onchange={() => toggleUploadSelection(upload.uuid)}
									/>
								</label>
							</td>
						{/if}
						<td><code class="uuid">{upload.uuid}</code></td>
						<td class="nowrap">{formatSize(upload.size)}</td>
						<td><Time at={upload.started_at} /></td>
					</tr>
				{/each}
			</tbody>
		</table>
		{#if moreUploads}
			<div class="load-more">
				<button class="secondary" onclick={onloadmoreuploads} disabled={loadingMore === 'uploads'}>Load more</button>
			</div>
		{/if}
	</Card>
{/if}
