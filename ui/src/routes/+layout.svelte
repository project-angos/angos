<script lang="ts">
	import '../app.css';
	import { resolve } from '$app/paths';
	import { navigating, page } from '$app/state';
	import { onMount } from 'svelte';
	import ThemeSwitcher from '#lib/components/ThemeSwitcher.svelte';
	import SignIn from '#lib/components/SignIn.svelte';
	import ConfirmDialog from '#lib/components/ConfirmDialog.svelte';
	import ErrorState from '#lib/components/ErrorState.svelte';
	import NoticeBar from '#lib/components/NoticeBar.svelte';
	import { loadConfig, getRegistryName } from '#lib/config.svelte.js';
	import { completeSignIn } from '#lib/auth.svelte.js';
	import { trail } from '#lib/trail.svelte.js';

	let { children } = $props();
	let registryName = $state('Angos');
	let signInError: string | null = $state(null);

	onMount(async () => {
		await loadConfig();
		registryName = getRegistryName();
		signInError = await completeSignIn();
	});

	const inJobs = $derived(page.url.pathname.startsWith(resolve('/jobs')));
</script>

<a class="skip" href="#content" onclick={(event) => {
	// Handled here: the anchor belongs to the manifest page's tabs.
	event.preventDefault();
	document.querySelector('main')?.focus();
}}>Skip to the content</a>

<header>
	<a class="brand" href={resolve('/')}>
		<svg viewBox="0 0 100 100" aria-hidden="true">
			<rect x="10" y="18" width="50" height="10" rx="3" fill="currentColor" />
			<rect x="10" y="36" width="60" height="10" rx="3" fill="currentColor" opacity="0.7" />
			<rect x="10" y="54" width="70" height="10" rx="3" fill="currentColor" opacity="0.5" />
			<rect x="10" y="72" width="80" height="10" rx="3" fill="currentColor" opacity="0.3" />
		</svg>
		<span>{registryName}</span>
	</a>
	<nav class="crumbs" aria-label="Breadcrumb">
		{#each trail.items as item, i (i)}
			<span class="sep" aria-hidden="true">/</span>
			{#if item.href && i < trail.items.length - 1}
				<a class="step" href={item.href}>{item.label}</a>
			{:else}
				<span class="here" aria-current="page">{item.label}</span>
			{/if}
		{/each}
	</nav>
	<nav class="pages" aria-label="Sections">
		<a href={resolve('/')} aria-current={inJobs ? undefined : 'true'}>Repositories</a>
		<a href={resolve('/jobs')} aria-current={inJobs ? 'true' : undefined}>Jobs</a>
	</nav>
	<div class="theme">
		<SignIn />
		<ThemeSwitcher />
	</div>
	{#if navigating.to}
		<div class="progress" aria-hidden="true"></div>
	{/if}
</header>

<main tabindex="-1">
	{#if signInError}
		<ErrorState title={signInError} />
	{/if}
	{@render children()}
</main>

<ConfirmDialog />
<NoticeBar />

<style>
	header {
		position: sticky;
		top: 0;
		z-index: 10;
		/* The border on top, so what is centred lands on a whole pixel. */
		height: calc(3rem + 1px);
		display: flex;
		align-items: center;
		gap: 0.5rem;
		padding: 0 0.875rem;
		background: var(--surface);
		border-bottom: 1px solid var(--border);
	}
	/* A navigation waiting on its data; a quick one never shows it. */
	.progress {
		position: absolute;
		left: 0;
		right: 0;
		bottom: -1px;
		height: 2px;
		background: var(--accent);
		transform-origin: left;
		animation: progress 10s cubic-bezier(0.1, 0.7, 0.2, 1) 0.2s both;
	}
	@keyframes progress {
		from {
			transform: scaleX(0);
		}
		to {
			transform: scaleX(0.9);
		}
	}
	/* The bottom leaves room for the notice bar, so it never hides the last row. */
	main {
		max-width: 75rem;
		margin: 0 auto;
		padding: 1.5rem 1.5rem 6rem;
		outline: none;
	}
	.skip {
		position: fixed;
		top: -4rem;
		left: 0.5rem;
		z-index: 30;
		padding: 0.5rem 0.75rem;
		border-radius: var(--radius);
		background: var(--accent);
		color: var(--accent-fg);
	}
	.skip:focus {
		top: 0.5rem;
	}

	.brand {
		flex: none;
		display: flex;
		align-items: center;
		gap: 0.5rem;
		padding: 0.25rem 0.5rem 0.25rem 0;
		color: var(--text);
		font-size: 1rem;
		font-weight: 600;
		letter-spacing: -0.01em;
		white-space: nowrap;
		text-decoration: none;
	}
	.brand svg {
		width: 1.25rem;
		height: 1.25rem;
		flex: none;
		color: var(--accent);
	}

	.crumbs {
		display: flex;
		align-items: center;
		gap: 0.5rem;
		min-width: 0;
		margin-right: auto;
	}
	.sep {
		color: var(--border-strong);
	}
	.brand span,
	.crumbs > * {
		text-box: trim-both cap alphabetic;
	}
	.here,
	.step {
		font-size: 0.9375rem;
		font-weight: 500;
		white-space: nowrap;
		/* What it clips keeps room for the descenders. */
		padding-block: 0.375rem;
		overflow: hidden;
		text-overflow: ellipsis;
	}
	/* A long current crumb, a digest, ellipsizes before the steps give way. */
	.step {
		flex: none;
		color: var(--muted);
		text-decoration: none;
	}
	.here {
		min-width: 6rem;
	}
	.step:hover {
		color: var(--text);
		text-decoration: none;
	}

	.pages {
		flex: none;
		display: flex;
		gap: 0.5rem;
	}
	.theme {
		flex: none;
		display: flex;
		align-items: center;
		gap: 0.5rem;
	}
	.pages a {
		align-content: center;
		text-box: trim-both cap alphabetic;
		height: 2rem;
		padding: 0 0.625rem;
		border: 1px solid var(--border-strong);
		border-radius: var(--radius);
		color: var(--muted);
		font-size: 0.9375rem;
		font-weight: 500;
		text-decoration: none;
		white-space: nowrap;
		transition: background 0.1s;
	}
	.pages a:hover {
		background: var(--hover);
		color: var(--text);
	}
	.pages a[aria-current] {
		border-color: var(--accent-border);
		background: var(--accent-soft);
		color: var(--accent-hover);
	}

	@media (max-width: 48rem) {
		/* The trail moves under the bar so the brand and the pages keep their line. */
		header {
			height: auto;
			flex-wrap: wrap;
			padding: 0.5rem 0.875rem;
		}
		.brand {
			margin-right: auto;
		}
		.crumbs {
			order: 1;
			flex: 1 1 60%;
			margin: 0;
		}
		.crumbs .sep:first-child {
			display: none;
		}
		.step {
			flex: 0 1 auto;
			min-width: 3rem;
		}
		.theme {
			order: 2;
		}
		main {
			padding: 1.25rem 1.25rem 6rem;
		}
	}
</style>
