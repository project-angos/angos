<script lang="ts">
	import { afterNavigate, beforeNavigate, goto } from '$app/navigation';
	import { page } from '$app/state';
	import { withQuery } from '#lib/utils.js';

	interface Props {
		/** What the text is looked for in, "name, tag or digest". */
		hint: string;
		/** How many rows the applied filter leaves, in words. */
		result?: string;
	}

	let { hint, result }: Props = $props();

	/** How long typing pauses before the filter applies. */
	const DELAY_MS = 250;

	// The URL holds the filter, so it survives a reload, the back button and a
	// shared link; the box holds what is typed until it gets there.
	const applied = $derived(page.url.searchParams.get('q') ?? '');
	let text = $state(page.url.searchParams.get('q') ?? '');
	let input: HTMLInputElement;
	let timer: ReturnType<typeof setTimeout> | undefined;

	beforeNavigate(() => clearTimeout(timer));
	afterNavigate(() => {
		if (document.activeElement !== input) text = applied;
	});

	function apply() {
		clearTimeout(timer);
		const q = text.trim();
		if (q !== applied) goto(withQuery(page.url, { q }), { replace: true, reset: false });
	}

	function clear() {
		text = '';
		apply();
		input.focus();
	}
</script>

<form
	class="filter"
	role="search"
	onsubmit={(event) => {
		event.preventDefault();
		apply();
	}}
>
	<label>
		Filter
		<input
			type="search"
			placeholder={hint}
			bind:this={input}
			bind:value={text}
			oninput={() => {
				clearTimeout(timer);
				timer = setTimeout(apply, DELAY_MS);
			}}
		/>
	</label>
	<span class="filter-result" role="status">{applied ? (result ?? '') : ''}</span>
	{#if applied}
		<button type="button" class="secondary" onclick={clear}>Clear filter</button>
	{/if}
</form>
