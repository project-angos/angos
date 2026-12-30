import { resolve } from '$app/paths';
import type { ManifestEntry, Platform, Manifest, Descriptor, ReferrerInfo, LayerEntry, LayerEntryKind, LayerListing, Secret, SecretKind } from './api';

export type AttestationType = 'slsa' | 'sbom' | 'signature' | 'vuln' | 'artifact';

type TreeRowKind = 'root' | 'child' | 'attestation' | 'referrer';

export interface TreeRowNode {
	digest: string;
	kind: TreeRowKind;
	/** Whether a following sibling exists (drives the `has-next` connector). */
	hasNext: boolean;
	/** Tags naming the row (root rows only). */
	tags: string[];
	/** Platform naming the row (child rows only). */
	platform?: Platform;
	/** What names an attestation or referrer row. */
	attestationType?: AttestationType;
	/** The referrer's annotations, carrying a scan summary when it is a report. */
	annotations?: Record<string, string>;
	pushed_at?: string;
	last_pulled_at?: string;
	/** Whether pushed/pulled columns show timestamps (true for root/child rows). */
	showDates: boolean;
	canExpand: boolean;
	children: TreeRowNode[];
}

/**
 * The listing as rows a recursive `TreeRow` renders: each manifest that is no
 * other's child or referrer, with its platform children and then its referrers.
 */
export function buildTreeRows(manifests: ManifestEntry[]): TreeRowNode[] {
	const referrerRows = (kind: 'attestation' | 'referrer', referrers: ReferrerInfo[]): TreeRowNode[] =>
		referrers.map((referrer, i) => ({
			digest: referrer.digest,
			kind,
			hasNext: i < referrers.length - 1,
			tags: [],
			attestationType: getAttestationType(referrer),
			annotations: referrer.annotations,
			showDates: false,
			canExpand: false,
			children: []
		}));
	const nested = new Set<string>();
	const childrenOf = new Map<string, TreeRowNode[]>();
	const referrersOf = new Map<string, ReferrerInfo[]>();
	for (const m of manifests) {
		// Skip a self-reference: a manifest that lists itself as a parent or
		// referrer must not exclude itself from the roots, or it renders nowhere.
		for (const parent of m.parents ?? []) {
			if (parent.digest === m.digest) continue;
			nested.add(m.digest);
			const referrers = m.referrers ?? [];
			childrenOf.set(parent.digest, [
				...(childrenOf.get(parent.digest) ?? []),
				{
					digest: m.digest,
					kind: 'child',
					hasNext: false,
					tags: [],
					platform: parent.platform,
					pushed_at: m.pushed_at,
					last_pulled_at: m.last_pulled_at,
					showDates: true,
					canExpand: referrers.length > 0,
					children: referrerRows('referrer', referrers)
				}
			]);
		}
		const referrers = (m.referrers ?? []).filter((referrer) => referrer.digest !== m.digest);
		for (const referrer of referrers) nested.add(referrer.digest);
		referrersOf.set(m.digest, referrers);
	}
	return manifests
		.filter((m) => !nested.has(m.digest))
		.map((m) => {
			const children = [
				...(childrenOf.get(m.digest) ?? []).sort((a, b) =>
					formatPlatform(a.platform).localeCompare(formatPlatform(b.platform))
				),
				...referrerRows('attestation', referrersOf.get(m.digest) ?? [])
			];
			children.forEach((child, idx) => {
				child.hasNext = idx !== children.length - 1;
			});
			return {
				digest: m.digest,
				kind: 'root',
				hasNext: false,
				tags: m.tags,
				pushed_at: m.pushed_at,
				last_pulled_at: m.last_pulled_at,
				showDates: true,
				canExpand: children.length > 0,
				children
			};
		});
}

const SLSA_ARTIFACT_TYPES = new Set([
	'application/vnd.in-toto+json',
]);

const SBOM_ARTIFACT_TYPES = new Set([
	'text/spdx',
	'text/spdx+xml',
	'text/spdx+json',
	'application/spdx+json',
	'application/vnd.cyclonedx',
	'application/vnd.cyclonedx+xml',
	'application/vnd.cyclonedx+json',
	'application/vnd.syft+json',
	'application/vnd.goharbor.harbor.sbom.v1',
]);

const SIGNATURE_ARTIFACT_TYPES = new Set([
	'application/vnd.cncf.notary.signature',
	'application/vnd.dev.cosign.artifact.sig.v1+json',
	'application/vnd.dev.cosign.simplesigning.v1+json',
	'application/vnd.dsse.envelope.v1+json',
	'application/vnd.dev.sigstore.bundle.v0.3+json',
]);

const SLSA_PREDICATE_TYPES = new Set([
	'https://slsa.dev/provenance/v0.2',
	'https://slsa.dev/provenance/v1',
]);

const SBOM_PREDICATE_TYPES = new Set([
	'https://spdx.dev/Document',
	'https://cyclonedx.org/bom',
]);

const VULN_ARTIFACT_TYPES = new Set([
	'application/sarif+json',
]);

const VULN_PREDICATE_TYPES = new Set([
	'https://cosign.sigstore.dev/attestation/vuln/v1',
	'https://in-toto.io/attestation/vulns/v0.1',
	'https://in-toto.io/attestation/vulns/v0.2',
]);

export function getAttestationType(referrer: ReferrerInfo): AttestationType {
	const artifactType = referrer.artifactType ?? '';
	const predicateType = referrer.annotations?.['in-toto.io/predicate-type'] ?? '';

	// The predicate names the content; the artifact type may only name the envelope.
	if (SLSA_PREDICATE_TYPES.has(predicateType)) return 'slsa';
	if (SBOM_PREDICATE_TYPES.has(predicateType)) return 'sbom';
	if (VULN_PREDICATE_TYPES.has(predicateType)) return 'vuln';

	if (SLSA_ARTIFACT_TYPES.has(artifactType)) return 'slsa';
	if (SBOM_ARTIFACT_TYPES.has(artifactType)) return 'sbom';
	if (SIGNATURE_ARTIFACT_TYPES.has(artifactType)) return 'signature';
	if (VULN_ARTIFACT_TYPES.has(artifactType)) return 'vuln';

	return 'artifact';
}

/** A tag cannot contain a colon and a digest always does (`algorithm:hex`). */
export function isDigest(reference: string): boolean {
	return reference.includes(':');
}

/** `path` with `reference` as it is pulled: a digest after an at, a tag after a colon. */
export function imageReference(path: string, reference: string): string {
	return `${path}${isDigest(reference) ? '@' : ':'}${reference}`;
}

export function manifestUrl(path: string, reference: string): string {
	return resolve(imageReference(path, reference));
}

/** A digest cut to what tells it apart, as Docker shortens an ID. */
export function shortDigest(digest: string): string {
	const [algorithm, hash = ''] = digest.split(':');
	return hash.length > 12 ? `${algorithm}:${hash.slice(0, 12)}` : digest;
}

/** The command that downloads what `reference` names, by the tool that reads it. */
export function pullCommand(host: string, path: string, reference: string, manifest: Manifest): string {
	const target = `${host}/${imageReference(path, reference)}`;
	if (manifest.config?.mediaType === 'application/vnd.cncf.helm.config.v1+json') {
		return isDigest(reference)
			? `helm pull oci://${target}`
			: `helm pull oci://${host}/${path} --version ${reference}`;
	}
	const isImage =
		!!manifest.manifests || !!manifest.layers?.some((layer) => /layer\.|rootfs/.test(layer.mediaType));
	return isImage && !manifest.artifactType ? `docker pull ${target}` : `oras pull ${target}`;
}

/** `url` with its query changed: an empty value drops its parameter. */
export function withQuery(
	url: Pick<URL, 'pathname' | 'search' | 'hash'>,
	changes: Record<string, string>
): string {
	const params = new URLSearchParams(url.search);
	for (const [name, value] of Object.entries(changes)) {
		if (value) params.set(name, value);
		else params.delete(name);
	}
	return `${url.pathname}${params.size > 0 ? `?${params}` : ''}${url.hash}`;
}

/** Whether any of `values` contains `filter`, ignoring case; an empty one matches all. */
export function matchesFilter(filter: string, ...values: (string | undefined)[]): boolean {
	const text = filter.toLowerCase();
	return text === '' || values.some((value) => value?.toLowerCase().includes(text));
}

/** `1 manifest`, `2 manifests`. */
export function plural(count: number, one: string, many = `${one}s`): string {
	return `${count} ${count === 1 ? one : many}`;
}

const WELL_KNOWN_ANNOTATIONS: Record<string, string> = {
	'org.opencontainers.image.created': 'Created',
	'org.opencontainers.image.authors': 'Authors',
	'org.opencontainers.image.url': 'Website',
	'org.opencontainers.image.documentation': 'Documentation',
	'org.opencontainers.image.source': 'Source code',
	'org.opencontainers.image.version': 'Version',
	'org.opencontainers.image.revision': 'Source revision',
	'org.opencontainers.image.vendor': 'Vendor',
	'org.opencontainers.image.licenses': 'Licenses',
	'org.opencontainers.image.title': 'Title',
	'org.opencontainers.image.description': 'Description',
	'org.opencontainers.image.base.digest': 'Base image digest',
	'org.opencontainers.image.base.name': 'Base image',
};

export function formatSize(bytes: number): string {
	const units = ['B', 'KB', 'MB', 'GB'];
	let i = 0;
	let size = bytes;
	while (size >= 1024 && i < units.length - 1) {
		size /= 1024;
		i++;
	}
	return `${size.toFixed(1)} ${units[i]}`;
}

export function formatPlatform(platform?: Platform): string {
	if (!platform) return '';
	let result = `${platform.os}/${platform.architecture}`;
	if (platform.variant) {
		result += `/${platform.variant}`;
	}
	return result;
}

const RELATIVE_UNITS: [Intl.RelativeTimeFormatUnit, number][] = [
	['year', 31536000],
	['month', 2592000],
	['day', 86400],
	['hour', 3600],
	['minute', 60]
];
const relative = new Intl.RelativeTimeFormat('en');
const exact = new Intl.DateTimeFormat('en-GB', {
	day: 'numeric',
	month: 'short',
	year: 'numeric',
	hour: '2-digit',
	minute: '2-digit'
});

/** How long ago in whole words, `3 days ago`; seconds are only noise. */
export function formatRelative(date: string, now = Date.now()): string {
	const seconds = Math.max(0, Math.floor((now - new Date(date).getTime()) / 1000));
	const [unit, size] = RELATIVE_UNITS.find(([, size]) => seconds >= size) ?? [];
	return unit && size ? relative.format(-Math.floor(seconds / size), unit) : 'just now';
}

/** The local date and time, the month in letters so its order cannot be misread. */
export function formatDate(date: string): string {
	return exact.format(new Date(date));
}

interface Explanation {
	/** What happened, in words. */
	what: string;
	/** What to do about it. */
	next: string;
	/** Whether doing the same again may work. */
	retry: boolean;
}

/** An `api` error as what happened and what to do next. */
export function explainError(error: string): Explanation {
	const status = Number(/^HTTP (\d{3})/.exec(error)?.[1]);
	if (!status) {
		return {
			what: 'The registry did not answer.',
			next: 'Check your network connection, then try again.',
			retry: true
		};
	}
	if (status === 401) {
		return {
			what: 'You are not signed in, or your sign-in expired.',
			next: 'Sign in, then try again.',
			retry: true
		};
	}
	if (status === 403) {
		return {
			what: 'Your account is not allowed to do this.',
			next: 'Ask whoever runs this registry for access. Trying again will not help.',
			retry: false
		};
	}
	if (status === 404) {
		return {
			what: 'It does not exist, or your account cannot see it.',
			next: 'Check the name in the address bar, or go back to the repositories.',
			retry: false
		};
	}
	if (status === 409) {
		return {
			what: 'A rule of this registry protects it, or something else changed it at the same time.',
			next: 'Try again once. If it fails again, a rule protects it.',
			retry: true
		};
	}
	if (status === 429 || status >= 500) {
		return {
			what: 'The registry has a problem. You did nothing wrong.',
			next: 'Wait a minute, then try again.',
			retry: true
		};
	}
	return {
		what: 'The registry refused the request.',
		next: 'Give the technical detail below to whoever runs this registry.',
		retry: false
	};
}

/**
 * A retention window in words, for stating how far back a listing reaches.
 * Truncates to the largest whole unit, which is what a configured window is
 * set in.
 */
export function formatRetention(seconds: number): string {
	const units: [number, string][] = [[86400, 'day'], [3600, 'hour'], [60, 'minute'], [1, 'second']];
	for (const [size, name] of units) {
		if (seconds >= size) {
			const value = Math.floor(seconds / size);
			return `${value} ${name}${value === 1 ? '' : 's'}`;
		}
	}
	return `${seconds} seconds`;
}

interface DeleteCascade {
	/** Children whose every parent is being deleted and that carry no tag. */
	platforms: string[];
	/** Referrers of everything removed, which have no subject left. */
	referrers: string[];
}

/**
 * What deleting `digests` would leave behind as untagged orphans, so the
 * delete can take it along: a child whose parents are all among the deleted
 * and that carries no tag of its own, and the referrers of everything removed,
 * recursively. A child another index still names, or anything tagged, stays,
 * since a tag is intent and a shared child is still in use. Only the referrers
 * the listing loaded are seen; a subject with more pages keeps the rest.
 *
 * A digest in `spared` is kept, and the walk does not pass through it: sparing
 * a platform manifest keeps its own referrers too, which is the point of
 * sparing it.
 */
export function deleteCascade(
	manifests: ManifestEntry[],
	digests: string[],
	spared: Set<string> = new Set()
): DeleteCascade {
	const byDigest = new Map(manifests.map((m) => [m.digest, m]));
	const childrenOf = new Map<string, ManifestEntry[]>();
	for (const m of manifests) {
		for (const parent of m.parents ?? []) {
			childrenOf.set(parent.digest, [...(childrenOf.get(parent.digest) ?? []), m]);
		}
	}
	const removed = new Set(digests);
	const platforms: string[] = [];
	const referrers: string[] = [];
	const queue = [...digests];
	for (let i = 0; i < queue.length; i++) {
		const digest = queue[i];
		for (const child of childrenOf.get(digest) ?? []) {
			const orphaned =
				!removed.has(child.digest) &&
				!spared.has(child.digest) &&
				child.tags.length === 0 &&
				(child.parents ?? []).every((parent) => removed.has(parent.digest));
			if (orphaned) {
				removed.add(child.digest);
				platforms.push(child.digest);
				queue.push(child.digest);
			}
		}
		for (const referrer of byDigest.get(digest)?.referrers ?? []) {
			const entry = byDigest.get(referrer.digest);
			if (
				!removed.has(referrer.digest) &&
				!spared.has(referrer.digest) &&
				(entry?.tags.length ?? 0) === 0
			) {
				removed.add(referrer.digest);
				referrers.push(referrer.digest);
				queue.push(referrer.digest);
			}
		}
	}
	return { platforms, referrers };
}

/**
 * What deleting `digests` removes and what it leaves, in words, for the user
 * to read before confirming.
 */
export function describeDelete(
	manifests: ManifestEntry[],
	digests: string[],
	spared: Set<string> = new Set()
): { removes: string[]; keeps: string[] } {
	const { platforms, referrers } = deleteCascade(manifests, digests, spared);
	const removed = new Set([...digests, ...platforms, ...referrers]);
	const tags = manifests.filter((m) => removed.has(m.digest)).flatMap((m) => m.tags);
	const shared = manifests.filter(
		(m) =>
			!removed.has(m.digest) &&
			!spared.has(m.digest) &&
			(m.parents ?? []).some((parent) => removed.has(parent.digest))
	).length;

	const removes = [
		digests.length === 1 ? `The manifest ${shortDigest(digests[0])}` : plural(digests.length, 'manifest')
	];
	if (tags.length > 0) removes.push(`${tags.length === 1 ? 'The tag' : 'The tags'} ${tags.join(', ')}`);
	if (platforms.length > 0) removes.push(plural(platforms.length, 'platform image'));
	if (referrers.length > 0) {
		removes.push(`${plural(referrers.length, 'attachment')}, such as signatures, SBOMs and scan reports`);
	}
	const keeps = [];
	if (spared.size > 0) {
		keeps.push(`${plural(spared.size, 'item')} you unticked, and anything attached to ${spared.size === 1 ? 'it' : 'them'}`);
	}
	if (shared > 0) keeps.push(`${plural(shared, 'platform image')} still in use elsewhere or tagged`);
	return { removes, keeps };
}

/** Whether a click on a row is meant for something in it: a control, or text being selected. */
export function isInteractiveTarget(event: MouseEvent): boolean {
	const target = event.target as HTMLElement;
	return (
		!!target.closest('button, a, label') || target.tagName === 'INPUT' || !!getSelection()?.toString()
	);
}

export function getAnnotationLabel(key: string): string {
	return WELL_KNOWN_ANNOTATIONS[key] ?? key;
}

export function isUrl(value: string): boolean {
	return value.startsWith('http://') || value.startsWith('https://');
}

export function isOrasArtifact(m: Manifest): boolean {
	if (m.artifactType) return true;
	if (m.config?.mediaType === 'application/vnd.oci.empty.v1+json') return true;
	return m.layers?.some(l => l.annotations?.['org.opencontainers.image.title']) ?? false;
}

export function getFileName(layer: Descriptor): string | null {
	return layer.annotations?.['org.opencontainers.image.title'] ?? null;
}

export interface NamespaceDescendant {
	path: string;
	label: string;
	tag_count?: number;
	manifest_count?: number;
	upload_count?: number;
}

/**
 * The namespaces sitting under `namespace`, named relative to it.
 *
 * A registry name such as `repo/team/app` creates no object at `repo/team`, so
 * an intermediate level holds no manifests of its own and would otherwise be a
 * dead end with nothing to click through to.
 */
export function descendantNamespaces(
	entries: { name: string; tag_count?: number; manifest_count?: number; upload_count?: number }[],
	namespace: string
): NamespaceDescendant[] {
	const prefix = `${namespace}/`;
	return entries
		.filter((entry) => entry.name.startsWith(prefix))
		.map((entry) => ({
			path: entry.name,
			label: entry.name.slice(prefix.length),
			tag_count: entry.tag_count,
			manifest_count: entry.manifest_count,
			upload_count: entry.upload_count
		}));
}

let started = false;

/**
 * Whether this is the first route load since the page loaded. It has no
 * previous page to keep on screen, so it renders at once and shows its data
 * when it arrives, where a navigation waits for the data instead.
 */
export function isFirstLoad(): boolean {
	const first = !started;
	started = true;
	return first;
}

/**
 * The repository owning `path`, which is the longest configured name that is
 * `path` itself or a prefix of it. A repository name may contain slashes, so a
 * browse path cannot be split into repository and namespace without this.
 * `null` when the path lies outside every repository, as an intermediate
 * segment does.
 */
export function resolveRepository(names: string[], path: string): string | null {
	let owner: string | null = null;
	for (const name of names) {
		if (path !== name && !path.startsWith(`${name}/`)) {
			continue;
		}
		if (owner === null || name.length > owner.length) {
			owner = name;
		}
	}
	return owner;
}

// ---- Layer filesystems ----

/** A tar stream the indexer can walk: plain or gzipped, not zstd. */
export function isFilesystemLayer(mediaType: string): boolean {
	return mediaType.includes('.tar') && !mediaType.endsWith('+zstd') && !mediaType.endsWith('.zst');
}

export interface FsNode {
	name: string;
	path: string;
	kind: LayerEntryKind;
	/** Absent for a directory no layer listed but a path implies. */
	entry: LayerEntry | null;
	/** Index of the layer that last set this node. */
	layer: number;
	children: Map<string, FsNode>;
}

interface FsDeletion {
	path: string;
	/** Index of the layer whose whiteout removed it. */
	layer: number;
}

/** A file's bytes, still stored in its layer, that a later layer overwrote or removed. */
interface FsWaste {
	/** The file as its layer holds it, gone from the tree. */
	node: FsNode;
	size: number;
	by: number;
	/** `unchanged` when the file was overwritten with the same bytes. */
	change: 'replaced' | 'unchanged' | 'removed';
}

interface FsTree {
	root: FsNode;
	deletions: FsDeletion[];
	/** Largest first. */
	wasted: FsWaste[];
}

function fsDir(name: string, path: string, layer: number): FsNode {
	return { name, path, kind: 'dir', entry: null, layer, children: new Map() };
}

/** Records the bytes of every file under a node that layer `by` drops, `next` taking its place. */
function fsDrop(node: FsNode, by: number, next: LayerEntry | null, wasted: FsWaste[]) {
	const size = node.kind === 'file' ? (node.entry?.size ?? 0) : 0;
	if (size > 0) {
		const sha256 = node.entry?.content?.sha256;
		const change = !next ? 'removed' : sha256 && sha256 === next.content?.sha256 ? 'unchanged' : 'replaced';
		wasted.push({ node, size, by, change });
	}
	for (const child of node.children.values()) fsDrop(child, by, null, wasted);
}

/**
 * Applies the layers in order the way a runtime does: an entry replaces the
 * lower layers' one, a whiteout removes a path and everything under it, an
 * opaque marker empties a directory of what the lower layers put there.
 */
export function mergeLayers(listings: LayerListing[]): FsTree {
	const root = fsDir('', '', -1);
	const deletions: FsDeletion[] = [];
	const wasted: FsWaste[] = [];
	const parentOf = (path: string, layer: number): FsNode => {
		let node = root;
		const parts = path.split('/');
		for (const part of parts.slice(0, -1)) {
			let child = node.children.get(part);
			if (!child) {
				child = fsDir(part, node.path ? `${node.path}/${part}` : part, layer);
				node.children.set(part, child);
			}
			node = child;
		}
		return node;
	};
	listings.forEach((listing, layer) => {
		for (const entry of listing.entries) {
			const name = entry.path.split('/').pop() ?? entry.path;
			if (entry.kind === 'opaque') {
				const dir = parentOf(`${entry.path}/x`, layer);
				for (const child of dir.children.values()) {
					deletions.push({ path: child.path, layer });
					fsDrop(child, layer, null, wasted);
				}
				dir.children.clear();
				continue;
			}
			const parent = parentOf(entry.path, layer);
			const existing = parent.children.get(name);
			if (entry.kind === 'whiteout') {
				if (existing) {
					parent.children.delete(name);
					deletions.push({ path: entry.path, layer });
					fsDrop(existing, layer, null, wasted);
				}
				continue;
			}
			const merged = entry.kind === 'dir' && existing?.kind === 'dir';
			if (existing && !merged) fsDrop(existing, layer, entry, wasted);
			parent.children.set(name, {
				name,
				path: entry.path,
				kind: entry.kind,
				entry,
				layer,
				// A directory listed again keeps what lower layers put in it.
				children: merged ? existing.children : new Map()
			});
		}
	});
	wasted.sort((a, b) => b.size - a.size);
	return { root, deletions, wasted };
}

/** Files of the merged tree holding the same bytes. */
interface FsDuplicate {
	size: number;
	nodes: FsNode[];
}

/** The tree's sets of identical files, the most bytes spent on copies first. */
export function fsDuplicates(root: FsNode): FsDuplicate[] {
	const sets = new Map<string, FsDuplicate>();
	const walk = (node: FsNode) => {
		const sha256 = node.kind === 'file' && node.entry?.size ? node.entry.content?.sha256 : undefined;
		if (sha256 && node.entry) {
			const set = sets.get(sha256) ?? { size: node.entry.size, nodes: [] };
			set.nodes.push(node);
			sets.set(sha256, set);
		}
		node.children.forEach(walk);
	};
	walk(root);
	return [...sets.values()].filter((set) => set.nodes.length > 1).sort((a, b) => fsCopies(b) - fsCopies(a));
}

type FsRisk = 'setuid' | 'setgid' | 'capabilities' | 'world-writable';

interface FsRisky {
	node: FsNode;
	risks: FsRisk[];
}

/**
 * What the image runs with raised privileges or lets anyone change, by path:
 * setuid and setgid files, files granted Linux capabilities, and
 * world-writable files and folders, a sticky folder such as `/tmp` aside.
 */
export function fsRisks(root: FsNode): FsRisky[] {
	const found: FsRisky[] = [];
	const walk = (node: FsNode) => {
		const mode = node.entry?.mode ?? 0;
		const file = node.kind === 'file' || node.kind === 'hardlink';
		const risks: FsRisk[] = [];
		if (file && mode & 0o4000) risks.push('setuid');
		if (file && mode & 0o2000) risks.push('setgid');
		if (file && node.entry?.capabilities?.length) risks.push('capabilities');
		if ((file || (node.kind === 'dir' && !(mode & 0o1000))) && mode & 0o002) risks.push('world-writable');
		if (risks.length > 0) found.push({ node, risks });
		node.children.forEach(walk);
	};
	walk(root);
	return found.sort((a, b) => a.node.path.localeCompare(b.node.path));
}

/** The bytes spent on a set's copies beyond the first. */
export function fsCopies(set: FsDuplicate): number {
	return set.size * (set.nodes.length - 1);
}

/** `0o4755` as `rwsr-xr-x`: setuid, setgid and sticky show on the execute bit, as `ls` shows them. */
export function formatMode(mode: number): string {
	return 'rwxrwxrwx'
		.split('')
		.map((bit, i) => {
			const set = (mode >> (8 - i)) & 1;
			if (i % 3 !== 2 || !((mode >> (11 - (i - 2) / 3)) & 1)) return set ? bit : '-';
			const letter = i === 8 ? 't' : 's';
			return set ? letter : letter.toUpperCase();
		})
		.join('');
}

/** The children of a node, directories first, each group by name. */
export function sortedChildren(node: FsNode): FsNode[] {
	return [...node.children.values()].sort((a, b) => {
		const dirs = Number(b.kind === 'dir') - Number(a.kind === 'dir');
		return dirs || a.name.localeCompare(b.name);
	});
}

/** What a tree is narrowed to: a set of layers to focus, and a path fragment. */
export interface FsMatcher {
	layers: Set<number>;
	text: string;
}

export function fsMatches(matcher: FsMatcher, node: FsNode): boolean {
	return (
		(matcher.layers.size === 0 || matcher.layers.has(node.layer)) &&
		(matcher.text === '' || node.path.toLowerCase().includes(matcher.text))
	);
}

/** A node stays in a narrowed tree when it or anything under it matches. */
export function fsVisible(matcher: FsMatcher, node: FsNode): boolean {
	return fsMatches(matcher, node) || [...node.children.values()].some((c) => fsVisible(matcher, c));
}

/** One row of the tree view, with what its guide lines need. */
interface FsTreeRow {
	node: FsNode;
	depth: number;
	/** Whether each ancestor column carries a continuing guide line. */
	guides: boolean[];
	/** Whether a sibling follows, so the row's own guide line continues. */
	hasNext: boolean;
	open: boolean;
}

/**
 * The rows the tree view shows, in order: a narrowed tree opens itself. Each
 * node's visibility is settled once, so narrowing costs one pass over the tree.
 */
export function fsRows(root: FsNode, expanded: Set<string>, matcher: FsMatcher): FsTreeRow[] {
	const filtering = matcher.layers.size > 0 || matcher.text !== '';
	const visible = new Map<FsNode, boolean>();
	const shown = (node: FsNode): boolean => {
		let seen = visible.get(node);
		if (seen === undefined) {
			seen = fsMatches(matcher, node) || [...node.children.values()].some(shown);
			visible.set(node, seen);
		}
		return seen;
	};
	const rows: FsTreeRow[] = [];
	const walk = (dir: FsNode, depth: number, guides: boolean[]) => {
		const kids = sortedChildren(dir).filter((child) => !filtering || shown(child));
		kids.forEach((node, i) => {
			const hasNext = i < kids.length - 1;
			const open = node.kind === 'dir' && (matcher.text !== '' || expanded.has(node.path));
			rows.push({ node, depth, guides, hasNext, open });
			if (open) walk(node, depth + 1, [...guides, hasNext]);
		});
	};
	walk(root, 0, []);
	return rows;
}

/** Whether two nodes are the same layer's entry at the same path. */
export function fsSame(a: FsNode | null, b: FsNode | null): boolean {
	return !!a && !!b && a.layer === b.layer && a.path === b.path;
}

export const SECRET_LABELS: Record<SecretKind, string> = {
	'private-key': 'Private key',
	'aws-credentials': 'AWS credentials',
	'registry-auth': 'Registry login',
	'npm-token': 'npm token',
	'git-credentials': 'Git credentials',
	netrc: 'netrc login',
	'github-token': 'GitHub token',
	'gitlab-token': 'GitLab token',
	'slack-token': 'Slack token',
	'stripe-key': 'Stripe key',
	'aws-access-key': 'AWS access key ID',
	kubeconfig: 'Kubernetes credentials'
};

/** A file's secrets by kind, each with the lines it is on. */
export function secretKinds(secrets: Secret[]): [SecretKind, number[]][] {
	const kinds = new Map<SecretKind, number[]>();
	for (const { kind, line } of secrets) kinds.set(kind, [...(kinds.get(kind) ?? []), line]);
	return [...kinds];
}

/** The parent folder's path, `''` at the top. */
export function fsParent(path: string): string {
	return path.slice(0, Math.max(path.lastIndexOf('/'), 0));
}

/**
 * Where a symlink leads, through further links on the way, or null when it
 * leaves the image or loops. Anything but a symlink is its own target.
 */
export function fsResolve(root: FsNode, node: FsNode, hops = 16): FsNode | null {
	if (node.kind !== 'symlink' || !node.entry?.link) return node;
	if (hops === 0) return null;
	const link = node.entry.link;
	const parts = [...(link.startsWith('/') ? [] : fsParent(node.path).split('/')), ...link.split('/')];
	let current: FsNode | null = root;
	for (const part of parts) {
		if (!current || part === '' || part === '.') continue;
		if (part === '..') {
			current = fsNodeAt(root, fsParent(current.path));
			continue;
		}
		const child: FsNode | undefined = current.children.get(part);
		current = child ? fsResolve(root, child, hops - 1) : null;
	}
	return current;
}

/** The node at `path` under `root`, or the root when nothing is there. */
export function fsNodeAt(root: FsNode, path: string): FsNode {
	let node = root;
	for (const name of path.split('/').filter(Boolean)) {
		const child = node.children.get(name);
		if (!child) return root;
		node = child;
	}
	return node;
}

// ---- Vulnerability reports ----

export type Severity = 'critical' | 'high' | 'medium' | 'low' | 'unknown';
export const SEVERITIES: Severity[] = ['critical', 'high', 'medium', 'low', 'unknown'];

export interface ScanSummary {
	scanner?: string;
	counts: Record<Severity, number>;
	total: number;
}

/** The `io.angos.scan.*` annotations the scan handler writes on a report. */
export function parseScanSummary(annotations?: Record<string, string>): ScanSummary | null {
	if (!annotations) return null;
	const counts = {} as Record<Severity, number>;
	let present = false;
	for (const severity of SEVERITIES) {
		const value = annotations[`io.angos.scan.${severity}`];
		if (value !== undefined) present = true;
		counts[severity] = Number(value ?? 0) || 0;
	}
	if (!present) return null;
	const total = SEVERITIES.reduce((sum, severity) => sum + counts[severity], 0);
	return { scanner: annotations['io.angos.scan.scanner'], counts, total };
}

interface Finding {
	id: string;
	severity: Severity;
	pkg?: string;
	installed?: string;
	fixed?: string;
	description: string;
	url?: string;
}

export interface ParsedReport {
	findings: Finding[];
	summary: ScanSummary;
}

type SarifRule = {
	id?: string;
	shortDescription?: { text?: string };
	fullDescription?: { text?: string };
	helpUri?: string;
	properties?: { 'security-severity'?: string; tags?: string[] };
};
type SarifResult = {
	ruleId?: string;
	ruleIndex?: number;
	message?: { text?: string };
};

const SEVERITY_WORDS: Record<string, Severity> = {
	critical: 'critical',
	high: 'high',
	medium: 'medium',
	moderate: 'medium',
	low: 'low',
	negligible: 'low'
};

// The scanner's own severity word when it states one (Trivy tags its rule,
// Grype writes it into the message), else the CVSS score bucketed the way
// GitHub code scanning does. Mirrors the registry's summary.
function severityOf(rule: SarifRule | undefined, message: string): Severity {
	for (const tag of rule?.properties?.tags ?? []) {
		const word = SEVERITY_WORDS[tag.toLowerCase()];
		if (word) return word;
	}
	// Every marked word pair, as the registry reads them, not only the first.
	const words = message.split(/\s+/);
	for (let i = 0; i + 1 < words.length; i++) {
		const word = ['Severity:', 'A', 'An'].includes(words[i]) && SEVERITY_WORDS[words[i + 1].toLowerCase()];
		if (word) return word;
	}
	const score = Number(rule?.properties?.['security-severity']);
	if (score >= 9) return 'critical';
	if (score >= 7) return 'high';
	if (score >= 4) return 'medium';
	if (score > 0) return 'low';
	return 'unknown';
}

function field(message: string, label: string): string | undefined {
	return message.match(new RegExp(`${label}:\\s*([^\\n]*)`))?.[1]?.trim() || undefined;
}

/** A SARIF document from Trivy or Grype as a flat, sorted list of findings. */
export function parseSarif(document: unknown): ParsedReport {
	const run = (document as { runs?: unknown[] })?.runs?.[0] as
		| { tool?: { driver?: { name?: string; version?: string; rules?: SarifRule[] } }; results?: SarifResult[] }
		| undefined;
	const driver = run?.tool?.driver;
	const scanner = driver?.name ? `${driver.name}${driver.version ? ' ' + driver.version : ''}` : undefined;
	const rules = driver?.rules ?? [];
	const counts: Record<Severity, number> = { critical: 0, high: 0, medium: 0, low: 0, unknown: 0 };
	const findings: Finding[] = [];
	for (const result of run?.results ?? []) {
		const rule =
			(result.ruleIndex !== undefined ? rules[result.ruleIndex] : undefined) ??
			rules.find((candidate) => candidate.id === result.ruleId);
		const message = result.message?.text ?? '';
		const severity = severityOf(rule, message);
		counts[severity] += 1;
		// Trivy lists "Package:", "Installed Version:" and "Fixed Version:";
		// Grype says "in <kind> package: <name>, version <v>".
		const grype = message.match(/package:\s*([^,\s]+),\s*version\s+(\S+)/i);
		findings.push({
			id: result.ruleId ?? rule?.id ?? '?',
			severity,
			pkg: field(message, 'Package') ?? grype?.[1],
			installed: field(message, 'Installed Version') ?? grype?.[2],
			fixed: field(message, 'Fixed Version'),
			description:
				rule?.shortDescription?.text ?? rule?.fullDescription?.text ?? message.split('\n')[0],
			url: typeof rule?.helpUri === 'string' && isUrl(rule.helpUri) ? rule.helpUri : undefined
		});
	}
	const rank = (severity: Severity) => SEVERITIES.indexOf(severity);
	findings.sort((a, b) => rank(a.severity) - rank(b.severity) || a.id.localeCompare(b.id));
	return { findings, summary: { scanner, counts, total: findings.length } };
}

export interface Vulnerability {
	id: string;
	severity: Severity;
	description: string;
	url?: string;
	packages: { name?: string; installed?: string; fixed?: string }[];
}

/** The findings, sorted by severity, grouped by vulnerability at its worst one. */
export function groupFindings(findings: Finding[]): Vulnerability[] {
	const groups = new Map<string, Vulnerability>();
	for (const { id, severity, description, url, pkg, installed, fixed } of findings) {
		const group = groups.get(id) ?? { id, severity, description, url, packages: [] };
		group.packages.push({ name: pkg, installed, fixed });
		groups.set(id, group);
	}
	return [...groups.values()];
}

/**
 * The worst severity the reports hold, with the most findings one of them has
 * at it. Not their sum: an index's platforms mostly share their findings.
 */
export function worstFinding(summaries: ScanSummary[]): { severity: Severity; count: number } | null {
	for (const severity of SEVERITIES) {
		const count = Math.max(0, ...summaries.map((summary) => summary.counts[severity]));
		if (count > 0) return { severity, count };
	}
	return null;
}

/** The newest vulnerability report among `referrers` that carries a summary. */
export function latestScanReport(referrers: ReferrerInfo[]): ReferrerInfo | null {
	const reports = referrers.filter(
		(referrer) => getAttestationType(referrer) === 'vuln' && parseScanSummary(referrer.annotations)
	);
	reports.sort((a, b) =>
		(b.annotations?.['org.opencontainers.image.created'] ?? '').localeCompare(
			a.annotations?.['org.opencontainers.image.created'] ?? ''
		)
	);
	return reports[0] ?? null;
}
