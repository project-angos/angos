<script lang="ts">
	import { formatDate, formatRelative } from '#lib/utils.js';

	let { at }: { at: string } = $props();
</script>

<time datetime={at} title={at}>
	{formatDate(at)}
	<span class="ago">{formatRelative(at)}</span>
</time>

<style>
	time {
		white-space: nowrap;
	}
	.ago {
		display: block;
		color: var(--muted);
		font-size: 0.875rem;
	}
</style>
