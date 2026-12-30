<script lang="ts">
	import { onMount } from 'svelte';
	import { initTheme, setTheme, getThemePreference, type ThemePreference } from '#lib/theme.svelte.js';

	const themes: [ThemePreference, string][] = [
		['light', 'Light theme'],
		['dark', 'Dark theme'],
		['system', 'System theme']
	];
	const current = $derived(getThemePreference());

	onMount(initTheme);
</script>

<div class="theme-switcher" role="group" aria-label="Theme">
	{#each themes as [theme, label]}
		<button
			class:active={current === theme}
			onclick={() => setTheme(theme)}
			title={label}
			aria-label={label}
			aria-pressed={current === theme}
		>
			<svg viewBox="0 0 24 24" aria-hidden="true">
				{#if theme === 'light'}
					<circle cx="12" cy="12" r="4" />
					<path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M4.93 19.07l1.41-1.41M17.66 6.34l1.41-1.41" />
				{:else if theme === 'dark'}
					<path d="M21 12.79A9 9 0 1111.21 3 7 7 0 0021 12.79z" />
				{:else}
					<rect x="2" y="3" width="20" height="14" rx="2" />
					<path d="M8 21h8M12 17v4" />
				{/if}
			</svg>
		</button>
	{/each}
</div>

<style>
	.theme-switcher {
		display: inline-flex;
		flex: none;
		border: 1px solid var(--border-strong);
		border-radius: var(--radius);
		overflow: hidden;
	}
	/* Square, the divider beside it left out; 2rem tall with the outer border. */
	button {
		box-sizing: content-box;
		width: calc(2rem - 2px);
		height: calc(2rem - 2px);
		padding: 0;
		border-radius: 0;
		background: var(--surface);
		color: var(--muted);
		box-shadow: none;
	}
	button + button {
		border-left: 1px solid var(--border);
	}
	button:hover {
		background: var(--hover);
		color: var(--text);
	}
	/* The control clips what overflows it, so the ring goes inside. */
	button:focus-visible {
		outline-offset: -2px;
	}
	button.active {
		background: var(--accent-soft);
		color: var(--accent-hover);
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
