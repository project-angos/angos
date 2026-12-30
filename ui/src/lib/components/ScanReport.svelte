<script lang="ts">
	import { page } from '$app/state';
	import { fetchBlobJson, type Manifest } from '#lib/api.js';
	import { groupFindings, matchesFilter, parseSarif, plural, SEVERITIES, withQuery, type ParsedReport } from '#lib/utils.js';
	import Card from './Card.svelte';
	import FilterBox from './FilterBox.svelte';
	import LoadingState from './LoadingState.svelte';
	import ErrorState from './ErrorState.svelte';

	interface Props {
		namespace: string;
		manifest: Manifest;
	}

	let { namespace, manifest }: Props = $props();
	let report = $state<ParsedReport | null>(null);
	let error = $state<string | null>(null);
	let loading = $state(true);

	const layer = $derived(
		manifest.layers?.find((l) => l.mediaType === 'application/sarif+json') ?? manifest.layers?.[0]
	);

	$effect(() => load(layer?.digest));

	function load(digest: string | undefined) {
		if (!digest) {
			loading = false;
			return;
		}
		loading = true;
		error = null;
		fetchBlobJson<unknown>(namespace, digest).then((result) => {
			if (result.data) {
				report = parseSarif(result.data);
			} else {
				error = result.error;
			}
			loading = false;
		});
	}

	const vulnerabilities = $derived(groupFindings(report?.findings ?? []));
	// Findings, as every other view counts them, so a number stays the same from
	// one page to the next.
	const present = $derived(
		SEVERITIES.map((severity) => ({
			severity,
			count: vulnerabilities
				.filter((one) => one.severity === severity)
				.reduce((sum, one) => sum + one.packages.length, 0)
		})).filter(({ count }) => count > 0)
	);
	const severity = $derived(page.url.searchParams.get('severity') ?? '');
	const shown = $derived(
		vulnerabilities.filter(
			(one) =>
				(severity === '' || one.severity === severity) &&
				matchesFilter(
					page.url.searchParams.get('q') ?? '',
					one.id,
					one.description,
					...one.packages.map((affected) => affected.name)
				)
		)
	);
</script>

<Card title="Vulnerabilities">
	{#if loading}
		<LoadingState message="Loading the report" />
	{:else if error}
		<ErrorState title="Could not load the report." {error} onretry={() => load(layer?.digest)} />
	{:else if !report}
		<ErrorState title="This report holds no findings file, so there is nothing to show." />
	{:else if vulnerabilities.length === 0}
		<p class="empty">The scanner found no known vulnerability.</p>
	{:else}
		<div class="toolbar">
			<nav class="view-toggle" aria-label="Severity">
				<a
					href={withQuery(page.url, { severity: '' })}
					aria-current={severity === '' ? 'true' : undefined}
					data-sveltekit-reset="false">All {report.findings.length}</a
				>
				{#each present as option (option.severity)}
					<a
						href={withQuery(page.url, { severity: option.severity })}
						aria-current={severity === option.severity ? 'true' : undefined}
						data-sveltekit-reset="false">{option.severity} {option.count}</a
					>
				{/each}
			</nav>
			<FilterBox hint="CVE, package or description" result="{plural(shown.length, 'vulnerability', 'vulnerabilities')} found" />
		</div>
		{#if report.findings.length > vulnerabilities.length}
			<p class="counting">
				{plural(vulnerabilities.length, 'vulnerability', 'vulnerabilities')}, {report.findings.length} findings: each affected
				package counts as one finding.
			</p>
		{/if}
		{#if shown.length > 0}
			<table>
				<thead>
					<tr>
						<th class="col-medium">Severity</th>
						<th>Vulnerability</th>
						<th>Affected packages</th>
					</tr>
				</thead>
				<tbody>
					{#each shown as vulnerability (vulnerability.id)}
						<tr>
							<td><span class="severity severity-{vulnerability.severity}">{vulnerability.severity}</span></td>
							<td class="description">
								{#if vulnerability.url}
									<a href={vulnerability.url} target="_blank" rel="noreferrer">{vulnerability.id}</a>
								{:else}
									<strong>{vulnerability.id}</strong>
								{/if}
								<div>{vulnerability.description}</div>
							</td>
							<td>
								{#each vulnerability.packages as affected}
									<div class="package">
										<strong>{affected.name ?? 'package not stated'}</strong>
										{affected.installed ?? ''}
										{#if affected.fixed}
											<span class="fixed">fixed in {affected.fixed}</span>
										{:else}
											<span class="muted">no fix listed</span>
										{/if}
									</div>
								{/each}
							</td>
						</tr>
					{/each}
				</tbody>
			</table>
		{:else}
			<p class="empty">Nothing matches this filter.</p>
		{/if}
	{/if}
</Card>

<style>
	.toolbar {
		display: flex;
		flex-wrap: wrap;
		justify-content: space-between;
		align-items: center;
		gap: 0.75rem;
		padding: 0.75rem 0.875rem;
		border-bottom: 1px solid var(--border);
	}
	.counting {
		margin: 0;
		padding: 0.75rem 0.875rem;
		border-bottom: 1px solid var(--border);
		color: var(--muted);
	}
	.view-toggle {
		text-transform: capitalize;
	}
	.description {
		max-width: 32rem;
	}
	.package + .package {
		margin-top: 0.25rem;
	}
	.fixed {
		color: var(--ok-fg);
	}
</style>
