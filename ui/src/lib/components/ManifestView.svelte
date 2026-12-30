<script module lang="ts">
	/** Open once opened, on every manifest, so going back finds it as it was left. */
	const technical = $state({ open: false });
</script>

<script lang="ts">
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { blobUrl, fetchReferrers, type Descriptor, type ParentRef, type Manifest, type ReferrerInfo } from '#lib/api.js';
	import {
		formatPlatform,
		formatSize,
		isInteractiveTarget,
		manifestUrl,
		getAttestationType,
		latestScanReport,
		parseScanSummary,
		isOrasArtifact,
		getFileName,
		isFilesystemLayer,
		pullCommand,
		worstFinding
	} from '#lib/utils.js';
	import Card from './Card.svelte';
	import CopyButton from './CopyButton.svelte';
	import TagList from './TagList.svelte';
	import PlatformBadge from './PlatformBadge.svelte';
	import AttestationBadge from './AttestationBadge.svelte';
	import AnnotationToggle from './AnnotationToggle.svelte';
	import AnnotationList from './AnnotationList.svelte';
	import DigestLink from './DigestLink.svelte';
	import PullHistory from './PullHistory.svelte';
	import ScanSummary from './ScanSummary.svelte';
	import Time from './Time.svelte';
	import LayerBrowser from './LayerBrowser.svelte';
	import VulnTab from './VulnTab.svelte';

	interface Props {
		path: string;
		/** The tag or digest this view was addressed by; pulls are keyed by it. */
		reference: string;
		manifest: Manifest;
		digest: string | null;
		tags: string[];
		pushedAt?: string;
		referencedBy: ParentRef[];
		parentTags: Record<string, string[]>;
		childReferrers: Map<string, ReferrerInfo[]>;
		childReferrersNext: Map<string, string>;
		loadingReferrers: string | null;
		onloadmorereferrers: (childDigest: string) => void;
		ondeletetag: (tag: string) => void;
		ondeletemanifest: () => void;
	}

	let {
		path,
		reference,
		manifest,
		digest,
		tags,
		pushedAt,
		referencedBy,
		parentTags,
		childReferrers,
		childReferrersNext,
		loadingReferrers,
		onloadmorereferrers,
		ondeletetag,
		ondeletemanifest
	}: Props = $props();

	let expandedAnnotations: Set<string> = $state(new Set());

	const ownReferrers = $derived(digest ? (childReferrers.get(digest) ?? []) : []);
	const platformManifests = $derived(
		(manifest.manifests ?? []).filter((m) => !m.annotations?.['vnd.docker.reference.digest'])
	);

	// The reports the Vulnerabilities tab shows: the manifest itself when it is
	// a report, an image's own report, or one per platform for an index.
	const isReport = $derived(manifest.artifactType === 'application/sarif+json');
	const latestReport = $derived(latestScanReport(ownReferrers));

	// A report's body holds whatever its pusher wrote; its entry under the
	// subject carries the scan summary only when angos attached it.
	let reportEntry: ReferrerInfo | null = $state(null);
	$effect(() => {
		const subject = manifest.subject?.digest;
		const report = digest;
		reportEntry = null;
		if (!isReport || !subject || !report) return;
		findReferrer(subject, report).then((entry) => {
			if (digest === report) reportEntry = entry;
		});
	});

	async function findReferrer(subject: string, report: string): Promise<ReferrerInfo | null> {
		let last: string | undefined;
		for (;;) {
			const { data } = await fetchReferrers(path, subject, last);
			const entry = data?.referrers.find((referrer) => referrer.digest === report);
			if (entry || !data?.next) return entry ?? null;
			last = data.next;
		}
	}

	const reports = $derived.by(() => {
		if (isReport && digest) {
			return [{ digest, annotations: reportEntry?.annotations }];
		}
		if (latestReport) {
			return [{ digest: latestReport.digest, annotations: latestReport.annotations }];
		}
		return platformManifests.flatMap((m) => {
			const report = latestScanReport(childReferrers.get(m.digest) ?? []);
			return report
				? [{ label: formatPlatform(m.platform), digest: report.digest, annotations: report.annotations }]
				: [];
		});
	});
	const summaries = $derived(
		reports.map((report) => parseScanSummary(report.annotations)).filter((summary) => summary !== null)
	);
	const worst = $derived(worstFinding(summaries));

	const command = $derived(pullCommand(location.host, path, reference, manifest));
	const isArtifact = $derived(isOrasArtifact(manifest));
	const layerBytes = $derived((manifest.layers ?? []).reduce((sum, layer) => sum + layer.size, 0));
	const attached = $derived([...new Set(ownReferrers.map(getAttestationType))]);

	// A plain image's tar layers, the ones the filesystem view is built from.
	const fsLayers = $derived(
		!manifest.subject && !manifest.artifactType
			? (manifest.layers ?? []).filter((layer) => isFilesystemLayer(layer.mediaType))
			: []
	);

	// Each tab is addressed by the URL's anchor, the overview by its absence.
	const tabs = $derived([
		{ id: 'overview', label: 'Overview' },
		...(reports.length > 0 ? [{ id: 'vulnerabilities', label: 'Vulnerabilities' }] : []),
		...(fsLayers.length > 0 ? [{ id: 'filesystem', label: 'Filesystem' }] : []),
		{ id: 'history', label: 'Pull history' }
	]);
	// The anchor is the tab's id, followed by what the tab shows: a platform for
	// Vulnerabilities, a file for Filesystem.
	const anchor = $derived(page.url.hash.slice(1));
	const active = $derived(anchor.split('/', 1)[0]);
	const rest = $derived(anchor.slice(active.length + 1));
	// An anchor naming a tab this manifest lacks falls back to the overview.
	const current = $derived(tabs.some((tab) => tab.id === active) ? active : 'overview');

	function toggleAnnotations(key: string) {
		const next = new Set(expandedAnnotations);
		if (!next.delete(key)) next.add(key);
		expandedAnnotations = next;
	}

	function handleRowClick(event: MouseEvent, targetDigest: string) {
		if (isInteractiveTarget(event)) return;
		goto(manifestUrl(path, targetDigest));
	}
</script>

{#snippet download(layer: Descriptor)}
	<a class="download-link" href={blobUrl(path, layer.digest)} download={getFileName(layer) ?? layer.digest}>Download</a>
{/snippet}

{#snippet annotationToggle(annotations: Record<string, string> | undefined, key: string)}
	{#if annotations && Object.keys(annotations).length > 0}
		<AnnotationToggle expanded={expandedAnnotations.has(key)} ontoggle={() => toggleAnnotations(key)} />
	{/if}
{/snippet}

<nav class="tabs" aria-label="Manifest sections">
	{#each tabs as tab (tab.id)}
		<!-- From the bare path, so a filter typed in one tab stays there. -->
		<a
			href="{page.url.pathname}{tab.id === 'overview' ? '' : `#${tab.id}`}"
			class:active={current === tab.id}
			aria-current={current === tab.id ? 'page' : undefined}
		>
			{tab.label}
			{#if tab.id === 'vulnerabilities' && summaries.length > 0}
				<span class="severity severity-{worst?.severity ?? 'clean'}">
					{worst ? `${worst.count} ${worst.severity}` : 'none'}
				</span>
			{/if}
		</a>
	{/each}
</nav>

{#if current === 'overview'}
	<section class="card overview" aria-label="Overview">
		<div class="pull">
			<h2>Download it with</h2>
			<div class="command">
				<code>{command}</code>
				<CopyButton text={command} label="Copy the command" caption="Copy" />
			</div>
		</div>
		<dl>
			<dt>Tags</dt>
			<dd><TagList {tags} getHref={(tag) => manifestUrl(path, tag)} /></dd>
			{#if platformManifests.length > 0}
				<dt>Platforms</dt>
				<dd class="chips">
					{#each platformManifests as m (m.digest)}
						<a href={manifestUrl(path, m.digest)}><PlatformBadge platform={m.platform} /></a>
					{/each}
				</dd>
			{/if}
			{#if manifest.layers}
				<dt>Download size</dt>
				<dd>{formatSize(layerBytes)}</dd>
			{:else if platformManifests.length > 0}
				<dt>Download size</dt>
				<dd>Depends on the platform. Open one to see its size.</dd>
			{/if}
			{#if pushedAt}
				<dt>Pushed</dt>
				<dd><Time at={pushedAt} /></dd>
			{/if}
			{#if !isArtifact}
				<dt>Vulnerabilities</dt>
				<dd>
					{#if summaries.length === 0}
						No scan report
					{:else}
						{#if summaries.length === 1}
							<ScanSummary annotations={reports[0].annotations} />
						{:else if worst}
							Up to <span class="severity severity-{worst.severity}">{worst.count} {worst.severity}</span> per platform.
						{:else}
							<span class="severity severity-clean">no findings</span>
						{/if}
						<a href="{page.url.pathname}#vulnerabilities">See the report</a>
					{/if}
				</dd>
			{/if}
			{#if attached.length > 0}
				<dt>Attached</dt>
				<dd class="chips">{#each attached as type (type)}<AttestationBadge {type} />{/each}</dd>
			{/if}
		</dl>
	</section>

	{#if isArtifact && manifest.layers && manifest.layers.length > 0}
		<Card title="Files" count={manifest.layers.length}>
			<table>
				<thead>
					<tr>
						<th>Name</th>
						<th>Type</th>
						<th class="col-narrow">Size</th>
						<th class="col-narrow"></th>
					</tr>
				</thead>
				<tbody>
					{#each manifest.layers as layer}
						<tr>
							<td class="filename">{getFileName(layer) ?? layer.digest}</td>
							<td>{layer.mediaType}</td>
							<td class="nowrap">{formatSize(layer.size)}</td>
							<td>{@render download(layer)}</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</Card>
	{/if}

	<details class="section" bind:open={technical.open}>
		<summary><span>Technical details</span></summary>
		<Card title="Manifest">
			<table>
				<tbody>
					<tr>
						<td class="label">Digest</td>
						<td>
							{#if digest}
								<a href={manifestUrl(path, digest)}><code>{digest}</code></a>
								<CopyButton text={digest} label="Copy the whole digest" />
							{/if}
						</td>
					</tr>
					<tr>
						<td class="label">Media type</td>
						<td>
							{manifest.mediaType ?? 'not stated'}
							{@render annotationToggle(manifest.annotations, 'root')}
						</td>
					</tr>
					{#if manifest.annotations && expandedAnnotations.has('root')}
						<AnnotationList annotations={manifest.annotations} />
					{/if}
					{#if manifest.artifactType}
						<tr>
							<td class="label">Artifact type</td>
							<td>{manifest.artifactType}</td>
						</tr>
					{/if}
					{#if manifest.subject}
						<tr>
							<td class="label">Attached to</td>
							<td>
								<DigestLink digest={manifest.subject.digest} href={manifestUrl(path, manifest.subject.digest)} />
								<span class="subject-meta">({manifest.subject.mediaType}, {formatSize(manifest.subject.size)})</span>
							</td>
						</tr>
					{/if}
				</tbody>
			</table>
		</Card>

		{#if manifest.config}
			<Card title="Config">
				<table>
					<tbody>
						<tr>
							<td class="label">Digest</td>
							<td>
								<DigestLink digest={manifest.config.digest} />
								{@render annotationToggle(manifest.config.annotations, 'config')}
							</td>
						</tr>
						<tr>
							<td class="label">Media type</td>
							<td>{manifest.config.mediaType}</td>
						</tr>
						<tr>
							<td class="label">Size</td>
							<td class="nowrap">{formatSize(manifest.config.size)}</td>
						</tr>
						{#if manifest.config.annotations && expandedAnnotations.has('config')}
							<AnnotationList annotations={manifest.config.annotations} />
						{/if}
					</tbody>
				</table>
			</Card>
		{/if}

		{#if manifest.layers && manifest.layers.length > 0}
			<Card title="Layers" count={manifest.layers.length}>
				<table>
					<thead>
						<tr>
							<th>Digest</th>
							<th>Media type</th>
							<th class="col-narrow">Size</th>
							<th class="col-narrow"></th>
						</tr>
					</thead>
					<tbody>
						{#each manifest.layers as layer}
							<tr>
								<td>
									<DigestLink digest={layer.digest} />
									{@render annotationToggle(layer.annotations, `layer:${layer.digest}`)}
								</td>
								<td>{layer.mediaType}</td>
								<td class="nowrap">{formatSize(layer.size)}</td>
								<td>{@render download(layer)}</td>
							</tr>
							{#if layer.annotations && expandedAnnotations.has(`layer:${layer.digest}`)}
								<tr class="annotations-row">
									<td colspan="4">
										<AnnotationList annotations={layer.annotations} format="inline" />
									</td>
								</tr>
							{/if}
						{/each}
					</tbody>
					<tfoot>
						<tr>
							<td colspan="2" class="total-label">Total</td>
							<td class="nowrap">{formatSize(layerBytes)}</td>
							<td></td>
						</tr>
					</tfoot>
				</table>
			</Card>
		{/if}

		{#if platformManifests.length > 0}
			<Card title="Platforms" count={platformManifests.length}>
				<table>
					<thead>
						<tr>
							<th>Digest</th>
							<th>Platform</th>
							<th>Media type</th>
							<th class="col-narrow">Size</th>
						</tr>
					</thead>
					<tbody>
						{#each platformManifests as m}
							{@const refs = childReferrers.get(m.digest) ?? []}
							<tr class="child-row clickable" onclick={(e) => handleRowClick(e, m.digest)}>
								<td class="has-children" class:expanded={refs.length > 0}>
									<span class="tree-toggle leaf"></span>
									<DigestLink digest={m.digest} href={manifestUrl(path, m.digest)} />
									{@render annotationToggle(m.annotations, `manifest:${m.digest}`)}
								</td>
								<td>
									<PlatformBadge platform={m.platform} />
								</td>
								<td>{m.mediaType}</td>
								<td class="nowrap">{formatSize(m.size)}</td>
							</tr>
							{#if m.annotations && expandedAnnotations.has(`manifest:${m.digest}`)}
								<tr class="annotations-row">
									<td colspan="4">
										<AnnotationList annotations={m.annotations} format="inline" />
									</td>
								</tr>
							{/if}
							{@const moreRefs = childReferrersNext.has(m.digest)}
							{#each refs as ref, ridx}
								{@const isLastRef = ridx === refs.length - 1 && !moreRefs}
								<tr class="child-row clickable" onclick={(e) => handleRowClick(e, ref.digest)}>
									<td class="tree-branch" class:has-next={!isLastRef}>
										<span class="tree-toggle leaf"></span>
										<DigestLink digest={ref.digest} href={manifestUrl(path, ref.digest)} />
									</td>
									<td class="nowrap">
										<AttestationBadge type={getAttestationType(ref)} />
										<ScanSummary annotations={ref.annotations} />
									</td>
									<td></td>
									<td></td>
								</tr>
							{/each}
							{#if moreRefs}
								<tr class="child-row">
									<td class="tree-branch">
										<span class="tree-toggle leaf"></span>
										<button
											class="secondary"
											onclick={() => onloadmorereferrers(m.digest)}
											disabled={loadingReferrers === m.digest}
										>
											Load more attachments
										</button>
									</td>
									<td></td>
									<td></td>
									<td></td>
								</tr>
							{/if}
						{/each}
					</tbody>
				</table>
			</Card>
		{/if}

		{#if ownReferrers.length > 0}
			<Card title="Attached to it" count={ownReferrers.length}>
				<table>
					<thead>
						<tr>
							<th>Digest</th>
							<th>Type</th>
						</tr>
					</thead>
					<tbody>
						{#each ownReferrers as ref}
							<tr class="clickable" onclick={(e) => handleRowClick(e, ref.digest)}>
								<td>
									<DigestLink digest={ref.digest} href={manifestUrl(path, ref.digest)} />
								</td>
								<td class="nowrap">
									<AttestationBadge type={getAttestationType(ref)} />
									<ScanSummary annotations={ref.annotations} />
								</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</Card>
		{/if}

		{#if referencedBy.length > 0}
			<Card title="Part of" count={referencedBy.length}>
				<table>
					<thead>
						<tr>
							<th>Digest</th>
							<th>Tags</th>
							<th>Platform</th>
						</tr>
					</thead>
					<tbody>
						{#each referencedBy as parent}
							<tr class="clickable" onclick={(e) => handleRowClick(e, parent.digest)}>
								<td>
									<DigestLink digest={parent.digest} href={manifestUrl(path, parent.digest)} />
								</td>
								<td>
									<TagList tags={parentTags[parent.digest] ?? []} getHref={(tag) => manifestUrl(path, tag)} />
								</td>
								<td>
									<PlatformBadge platform={parent.platform} />
								</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</Card>
		{/if}
	</details>

	<details class="section">
		<summary><span>Delete</span></summary>
		<div class="delete-actions">
			{#each tags as tag (tag)}
				<button type="button" class="danger quiet" onclick={() => ondeletetag(tag)}>Delete the tag {tag}…</button>
			{/each}
			<button type="button" class="danger quiet" onclick={ondeletemanifest}>Delete the whole manifest…</button>
		</div>
	</details>
{:else if current === 'history'}
	<!-- Keyed on the reference so navigating to another manifest drops the
	     history fetched for the previous one. -->
	{#key reference}
		<PullHistory namespace={path} target={reference} />
	{/key}
{:else if current === 'vulnerabilities'}
	<VulnTab namespace={path} {reports} platform={rest} ownManifest={isReport ? manifest : null} ownDigest={digest} />
{:else if current === 'filesystem'}
	<LayerBrowser namespace={path} layers={fsLayers} anchor={rest} />
{/if}

<style>
	.overview {
		padding: 1rem;
	}
	.pull h2 {
		margin: 0 0 0.5rem;
		font-size: 1rem;
	}
	.command {
		display: flex;
		flex-wrap: wrap;
		gap: 0.5rem;
		margin-bottom: 1.25rem;
	}
	.command code {
		flex: 1 1 20rem;
		min-height: 2.75rem;
		align-content: center;
		text-box: trim-both cap alphabetic;
		padding: 0.6rem 0.75rem;
		border-radius: var(--radius);
		box-shadow: var(--shadow-ring);
		font-size: 1rem;
		white-space: normal;
		overflow-wrap: anywhere;
	}
	dl {
		display: grid;
		grid-template-columns: max-content minmax(0, 1fr);
		gap: 0.75rem 1.5rem;
		margin: 0;
	}
	dt {
		color: var(--muted);
	}
	dd {
		margin: 0;
	}
	.chips {
		display: flex;
		flex-wrap: wrap;
		gap: 0.375rem;
	}
	.delete-actions {
		display: flex;
		flex-wrap: wrap;
		gap: 0.5rem;
	}
</style>
