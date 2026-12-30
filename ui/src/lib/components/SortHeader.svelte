<script lang="ts">
	import type { SortOrder } from '#lib/api.js';

	interface Props {
		label: string;
		/** The direction the listing is sorted in by this column, `null` when by another. */
		order: SortOrder | null;
		/** The page sorted by this column, or the other way when it already is. */
		href: string;
	}

	let { label, order, href }: Props = $props();
</script>

<th aria-sort={order === null ? undefined : order === 'asc' ? 'ascending' : 'descending'}>
	<a class="sort" {href} data-sveltekit-reset="false" data-sveltekit-preload-data="false">
		{label}<span aria-hidden="true">{order === null ? ' ↕' : order === 'asc' ? ' ↑' : ' ↓'}</span>
	</a>
</th>
