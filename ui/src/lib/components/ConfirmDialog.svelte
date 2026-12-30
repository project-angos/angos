<script lang="ts">
	import { confirmation, notice, type Failure } from '#lib/feedback.svelte.js';
	import ErrorState from './ErrorState.svelte';

	/** Clicks this soon after opening belong to a double click on what opened it. */
	const DOUBLE_CLICK_MS = 500;

	let dialog: HTMLDialogElement;
	let busy = $state(false);
	let failure: Failure | null = $state(null);
	let openedAt = 0;

	const current = $derived(confirmation.current);

	$effect(() => {
		if (!current) return;
		failure = null;
		openedAt = performance.now();
		dialog.showModal();
	});

	async function confirm() {
		if (!current || busy || performance.now() - openedAt < DOUBLE_CLICK_MS) return;
		busy = true;
		failure = await current.run();
		busy = false;
		if (failure) return;
		const { done } = current;
		dialog.close();
		notice.text = done;
		// What had the focus may be what was deleted.
		if (document.activeElement === document.body) document.querySelector('main')?.focus();
	}
</script>

<dialog
	bind:this={dialog}
	aria-labelledby="confirm-title"
	oncancel={(event) => {
		if (busy) event.preventDefault();
	}}
	onclose={() => (confirmation.current = null)}
>
	{#if current}
		<h2 id="confirm-title">{current.title}</h2>
		<div class="lists">
			<h3>This will be deleted</h3>
			<ul>
				{#each current.removes as item}<li>{item}</li>{/each}
			</ul>
			{#if current.keeps.length > 0}
				<h3>This will stay</h3>
				<ul>
					{#each current.keeps as item}<li>{item}</li>{/each}
				</ul>
			{/if}
		</div>
		<p><strong>You cannot undo this.</strong></p>
		{#if failure}
			<ErrorState title={failure.title} error={failure.error} />
		{/if}
		<div class="buttons">
			<!-- svelte-ignore a11y_autofocus -->
			<button type="button" class="secondary" autofocus disabled={busy} onclick={() => dialog.close()}>
				Cancel
			</button>
			<button type="button" class="danger" disabled={busy} onclick={confirm}>
				{busy ? 'Deleting…' : failure ? 'Try again' : current.action}
			</button>
		</div>
	{/if}
</dialog>

<style>
	dialog {
		width: min(32rem, calc(100vw - 2rem));
		padding: 1.5rem;
		border: 1px solid var(--border-strong);
		border-radius: var(--radius-lg);
		background: var(--surface);
		color: var(--text);
		box-shadow: var(--shadow-lg);
	}
	dialog::backdrop {
		background: rgba(0, 0, 0, 0.5);
	}
	h2 {
		margin: 0 0 1rem;
		font-size: 1.25rem;
		overflow-wrap: anywhere;
	}
	h3 {
		margin: 0;
		font-size: 1rem;
	}
	ul {
		margin: 0.25rem 0 1rem;
		padding-left: 1.25rem;
		overflow-wrap: anywhere;
	}
	.lists {
		max-height: 40vh;
		overflow-y: auto;
	}
	p {
		margin: 0 0 1rem;
	}
	.buttons {
		display: flex;
		flex-wrap: wrap;
		justify-content: flex-end;
		gap: 0.75rem;
	}
	.buttons button {
		min-height: 2.5rem;
		padding-inline: 1rem;
	}
</style>
