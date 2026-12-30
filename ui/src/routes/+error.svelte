<script lang="ts">
	import { resolve } from '$app/paths';
	import { page } from '$app/state';
	import ErrorState from '#lib/components/ErrorState.svelte';
</script>

<ErrorState title={page.error?.message ?? 'This page could not be shown.'} error="HTTP {page.status}" />
<p><a href={resolve('/')}>Go back to the repositories</a></p>
