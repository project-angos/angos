<script lang="ts">
	interface Props {
		tags: string[];
		getHref: (tag: string) => string;
		/** Asks to delete a tag; its button shows only when given. */
		ondelete?: (tag: string) => void;
	}

	let { tags, getHref, ondelete }: Props = $props();
</script>

{#each tags as tag (tag)}
	<span class="tag-item">
		<a class="tag" href={getHref(tag)}>{tag}</a>
		{#if ondelete}
			<button type="button" class="tag-delete" onclick={() => ondelete(tag)} aria-label="Delete the tag {tag}" title="Delete the tag {tag}">×</button>
		{/if}
	</span>
{:else}
	<span class="muted">untagged</span>
{/each}
