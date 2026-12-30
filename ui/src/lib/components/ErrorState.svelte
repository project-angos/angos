<script lang="ts">
	import { explainError } from '#lib/utils.js';

	interface Props {
		/** What did not happen, as a sentence. */
		title: string;
		/** The `api` error behind it, explained in words. */
		error?: string;
		/** Does the same again; offered only where that may work. */
		onretry?: () => void;
	}

	let { title, error, onretry }: Props = $props();
	const explanation = $derived(error ? explainError(error) : null);
</script>

<div class="error" role="alert">
	<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" width="20" height="20" aria-hidden="true">
		<circle cx="12" cy="12" r="10" />
		<path d="M12 7v6M12 16.5v.5" />
	</svg>
	<div>
		<strong>{title}</strong>
		{#if explanation}
			<p>{explanation.what} {explanation.next}</p>
			{#if onretry && explanation.retry}
				<button type="button" class="secondary" onclick={onretry}>Try again</button>
			{/if}
			<p class="detail">Technical detail: {error}</p>
		{/if}
	</div>
</div>
