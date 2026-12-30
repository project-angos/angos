<script lang="ts">
	import { parseScanSummary, SEVERITIES } from '#lib/utils.js';

	let { annotations }: { annotations?: Record<string, string> } = $props();
	const summary = $derived(parseScanSummary(annotations));
</script>

{#if summary}
	<span class="scan-summary">
		{#each SEVERITIES.filter((severity) => summary.counts[severity] > 0) as severity}
			<span class="severity severity-{severity}">{summary.counts[severity]} {severity}</span>
		{:else}
			<span class="severity severity-clean">no findings</span>
		{/each}
	</span>
{/if}
