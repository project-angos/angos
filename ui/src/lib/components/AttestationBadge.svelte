<script lang="ts">
	import type { AttestationType } from '#lib/utils.js';

	interface Props {
		type: AttestationType;
	}

	let { type }: Props = $props();

	const labels: Record<AttestationType, string> = {
		slsa: 'SLSA provenance',
		sbom: 'SBOM',
		signature: 'signature',
		vuln: 'vulnerability report',
		artifact: 'attachment',
	};
</script>

<span class="attestation attestation-{type}">{labels[type]}</span>
