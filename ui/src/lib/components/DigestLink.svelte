<script lang="ts">
	import { shortDigest } from '#lib/utils.js';
	import CopyButton from './CopyButton.svelte';

	interface Props {
		digest: string;
		href?: string;
	}

	let { digest, href }: Props = $props();
</script>

<span class="nowrap">
	{#if href}
		<a {href}><code title={digest}>{shortDigest(digest)}</code></a>
	{:else}
		<code title={digest}>{shortDigest(digest)}</code>
	{/if}
	<CopyButton text={digest} label="Copy the whole digest" />
</span>
