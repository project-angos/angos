<script lang="ts">
	import { goto } from '$app/navigation';
	import { formatPlatform, isInteractiveTarget, manifestUrl, plural, type TreeRowNode } from '#lib/utils.js';
	import AttestationBadge from './AttestationBadge.svelte';
	import DigestLink from './DigestLink.svelte';
	import PlatformBadge from './PlatformBadge.svelte';
	import ScanSummary from './ScanSummary.svelte';
	import TagList from './TagList.svelte';
	import Time from './Time.svelte';
	import TreeRow from './TreeRow.svelte';

	interface Props {
		path: string;
		node: TreeRowNode;
		depth: number;
		parentHasNext?: boolean;
		expanded: Set<string>;
		/** Whether the table has a column for the last pull. */
		pulls: boolean;
		selecting: boolean;
		selected: Set<string>;
		implied: Set<string>;
		ontoggleselect: (digest: string) => void;
		ontoggleexpand: (digest: string, event: MouseEvent) => void;
		ondeletetag: (tag: string) => void;
	}

	let {
		path,
		node,
		depth,
		parentHasNext = false,
		expanded,
		pulls,
		selecting,
		selected,
		implied,
		ontoggleselect,
		ontoggleexpand,
		ondeletetag
	}: Props = $props();

	const isExpanded = $derived(expanded.has(node.digest));
	const cellClass = $derived(
		depth === 0 ? 'has-children' : depth === 1 ? 'tree-branch' : 'nested-tree-branch'
	);
	const rowClass = $derived(depth === 0 ? 'root-row clickable' : 'child-row clickable');
	const href = $derived(manifestUrl(path, node.digest));
	/** What expanding the row shows, in words. */
	const contents = $derived.by(() => {
		const platforms = node.children.filter((child) => child.kind === 'child').length;
		const attachments = node.children.length - platforms;
		return [
			...(platforms > 0 ? [plural(platforms, 'platform')] : []),
			...(attachments > 0 ? [plural(attachments, 'attachment')] : [])
		].join(', ');
	});
	const name = $derived(node.tags[0] ?? (formatPlatform(node.platform) || 'this row'));
</script>

<tr class={rowClass} onclick={(e) => { if (!isInteractiveTarget(e)) goto(href); }}>
	{#if selecting}
		{@const isImplied = implied.has(node.digest)}
		<td class="col-select">
			<label title={isImplied ? 'Goes with the manifest above it; untick to keep it' : undefined}>
				<input
					type="checkbox"
					aria-label={`Select manifest ${node.digest}`}
					checked={selected.has(node.digest) || isImplied}
					onchange={() => ontoggleselect(node.digest)}
				/>
			</label>
		</td>
	{/if}
	<td
		class={cellClass}
		class:expanded={depth === 0 && isExpanded}
		class:has-next={depth > 0 && node.hasNext}
		class:has-attestations={depth === 1 && node.canExpand && isExpanded}
	>
		{#if depth === 2 && parentHasNext}<span class="parent-line"></span>{/if}
		{#if node.canExpand}
			<button
				type="button"
				class="tree-toggle"
				aria-expanded={isExpanded}
				aria-label="Show what {name} contains: {contents}"
				onclick={(e) => ontoggleexpand(node.digest, e)}
			>
				<span class="toggle-icon" aria-hidden="true">{isExpanded ? '−' : '+'}</span>
			</button>
			{#if depth === 1 && isExpanded}<span class="branch-line"></span>{/if}
		{:else}
			<span class="tree-toggle leaf"></span>
		{/if}
		{#if node.kind === 'root'}
			<TagList
				tags={node.tags}
				getHref={(tag) => manifestUrl(path, tag)}
				ondelete={selecting ? ondeletetag : undefined}
			/>
		{:else if node.kind === 'child'}
			<a class="row-link" {href}><PlatformBadge platform={node.platform} /></a>
		{:else if node.attestationType}
			<a class="row-link" {href}><AttestationBadge type={node.attestationType} /></a>
			<ScanSummary annotations={node.annotations} />
		{/if}
		{#if contents}<span class="contents">{contents}</span>{/if}
	</td>
	<td><DigestLink digest={node.digest} {href} /></td>
	<td>{#if node.showDates && node.pushed_at}<Time at={node.pushed_at} />{/if}</td>
	{#if pulls}
		<td>
			{#if node.showDates}
				{#if node.last_pulled_at}<Time at={node.last_pulled_at} />{:else}<span class="muted">no pull recorded</span>{/if}
			{/if}
		</td>
	{/if}
</tr>
{#if isExpanded}
	{#each node.children as child (`${child.kind}:${child.digest}`)}
		<TreeRow
			{path}
			node={child}
			depth={depth + 1}
			parentHasNext={node.hasNext}
			{expanded}
			{pulls}
			{selecting}
			{selected}
			{implied}
			{ontoggleselect}
			{ontoggleexpand}
			{ondeletetag}
		/>
	{/each}
{/if}

<style>
	.contents {
		margin-left: 0.25rem;
		color: var(--muted);
		font-size: 0.875rem;
		white-space: nowrap;
	}
</style>
