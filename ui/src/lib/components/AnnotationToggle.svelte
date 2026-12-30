<script lang="ts">
	interface Props {
		expanded: boolean;
		ontoggle: () => void;
	}

	let { expanded, ontoggle }: Props = $props();
</script>

<button type="button" class="link toggle-annotations" onclick={ontoggle} aria-expanded={expanded}>
	{expanded ? 'Hide annotations' : 'Show annotations'}
</button>
