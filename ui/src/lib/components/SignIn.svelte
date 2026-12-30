<script lang="ts">
	import { signIn, signOut, signedInAs, signInAvailable } from '#lib/auth.svelte.js';

	// Both track module state, so the control follows a sign-in that finishes
	// after it mounted and a configuration that loads after it.
	const available = $derived(signInAvailable());
	const subject = $derived(signedInAs());
</script>

{#if available}
	<div class="sign-in">
		{#if subject}
			<span class="who" title={subject}>{subject}</span>
			<button onclick={signOut}>Sign out</button>
		{:else}
			<button onclick={signIn}>Sign in</button>
		{/if}
	</div>
{/if}

<style>
	.sign-in {
		display: inline-flex;
		align-items: center;
		gap: 0.5rem;
		flex: none;
	}
	.who {
		max-width: 10rem;
		/* What it clips keeps room for the descenders. */
		padding-block: 0.375rem;
		text-box: trim-both cap alphabetic;
		color: var(--muted);
		font-size: 0.875rem;
		white-space: nowrap;
		overflow: hidden;
		text-overflow: ellipsis;
	}
	button {
		display: block;
		text-box: trim-both cap alphabetic;
		height: 2rem;
		padding: 0 0.625rem;
		border: 1px solid var(--border-strong);
		background: var(--surface);
		box-shadow: none;
		color: var(--muted);
	}
	button:hover {
		background: var(--hover);
		color: var(--text);
	}
</style>
