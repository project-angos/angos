<script lang="ts">
	import { afterNavigate } from '$app/navigation';
	import { notice } from '#lib/feedback.svelte.js';

	afterNavigate(({ type, from, to }) => {
		// Entering the app has nowhere to come from, and no notice to clear.
		if (type !== 'enter' && from?.url.pathname !== to?.url.pathname) notice.text = '';
	});
</script>

<!-- Always in the page, so a screen reader announces what appears in it, and
     over the content, so nothing moves when it does. -->
<div class="bar" role="status">
	{#if notice.text}
		<div class="notice-card">
			<svg viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5L20 7" /></svg>
			<span>{notice.text}</span>
			<button type="button" class="secondary" onclick={() => (notice.text = '')}>Dismiss</button>
		</div>
	{/if}
</div>

<style>
	.bar {
		position: fixed;
		inset: auto 1rem 1rem;
		z-index: 15;
		display: flex;
		justify-content: center;
		pointer-events: none;
	}
	.notice-card {
		pointer-events: auto;
		display: flex;
		align-items: center;
		gap: 0.75rem;
		max-width: 40rem;
		padding: 0.75rem 1rem;
		border: 1px solid var(--ok-border);
		border-radius: var(--radius-lg);
		background: linear-gradient(var(--ok-bg), var(--ok-bg)), var(--surface);
		box-shadow: var(--shadow-lg);
		overflow-wrap: anywhere;
	}
	svg {
		flex: none;
		width: 1.25rem;
		height: 1.25rem;
		fill: none;
		stroke: var(--ok-fg);
		stroke-width: 2.5;
		stroke-linecap: round;
		stroke-linejoin: round;
	}
</style>
