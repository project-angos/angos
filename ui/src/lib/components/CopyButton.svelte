<script module lang="ts">
	/** What was copied last. Its button says so until something else is copied. */
	const copied: { text: string | null } = $state({ text: null });

	/** Browsers offer no clipboard over plain HTTP, where a selection still copies. */
	function copySelection(text: string): boolean {
		const focused = document.activeElement;
		const area = document.createElement('textarea');
		area.value = text;
		area.style.position = 'fixed';
		area.style.opacity = '0';
		document.body.append(area);
		area.select();
		const done = document.execCommand('copy');
		area.remove();
		if (focused instanceof HTMLElement) focused.focus({ preventScroll: true });
		return done;
	}
</script>

<script lang="ts">
	interface Props {
		text: string;
		/** The accessible name, also the tooltip. */
		label: string;
		/** Shows this beside the icon, for the copy a page is mostly opened for. */
		caption?: string;
	}

	let { text, label, caption }: Props = $props();
	const done = $derived(copied.text === text);

	async function copy() {
		const ok = await (navigator.clipboard?.writeText(text) ?? Promise.reject()).then(
			() => true,
			() => copySelection(text)
		);
		copied.text = ok ? text : null;
		// Shows the text already selected, so it can still be copied by hand.
		if (!ok) prompt('Your browser refused to copy. Copy this text yourself:', text);
	}
</script>

<button
	type="button"
	class={caption ? 'secondary' : 'copy'}
	class:copied={done}
	onclick={copy}
	title={label}
	aria-label={done ? `${label} (copied)` : label}
>
	{#if done}
		<svg viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5L20 7" /></svg>
	{:else}
		<svg viewBox="0 0 24 24" aria-hidden="true">
			<rect x="9" y="9" width="12" height="12" rx="2" />
			<path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1" />
		</svg>
	{/if}
	{#if caption}<span>{done ? 'Copied' : caption}</span>{/if}
</button>

<style>
	.secondary {
		display: inline-flex;
	}
	span {
		text-box: trim-both cap alphabetic;
	}
	.copy {
		flex: none;
		padding: 0.25rem;
		border-radius: var(--radius-sm);
		background: none;
		box-shadow: none;
		color: var(--muted);
		vertical-align: middle;
	}
	.copy:hover {
		background: var(--hover);
		color: var(--text);
	}
	.copied,
	.copied:hover {
		color: var(--ok-fg);
	}
	svg {
		width: 1rem;
		height: 1rem;
		fill: none;
		stroke: currentColor;
		stroke-width: 2;
		stroke-linecap: round;
		stroke-linejoin: round;
	}
</style>
