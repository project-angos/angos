import { authHeaders, signInOnUnauthorized } from './auth.svelte';
import { isDigest } from './utils';

export interface Platform {
	os: string;
	architecture: string;
	variant?: string;
}

export interface Descriptor {
	mediaType: string;
	digest: string;
	size: number;
	artifactType?: string;
	platform?: Platform;
	annotations?: Record<string, string>;
}

export interface Manifest {
	mediaType?: string;
	artifactType?: string;
	subject?: Descriptor;
	config?: Descriptor;
	layers?: Descriptor[];
	manifests?: Descriptor[];
	annotations?: Record<string, string>;
}

export interface ParentRef {
	digest: string;
	platform?: Platform;
}

export interface ReferrerInfo {
	digest: string;
	artifactType?: string;
	annotations?: Record<string, string>;
}

export interface ManifestEntry {
	digest: string;
	tags: string[];
	parents?: ParentRef[];
	referrers?: ReferrerInfo[];
	referrers_next?: string;
	pushed_at?: string;
	last_pulled_at?: string;
}

interface PullEntry {
	client: string;
	/** Absent on pulls recorded before the address was. */
	client_ip?: string;
	/** How the client authenticated; absent on pulls recorded before it was. */
	method?: string;
	at: string;
}

/**
 * One page of a target's recorded pulls, newest first. `max_pulls` and
 * `max_age_secs` are the operator-configured history bounds; `next` is the
 * offset of the following page, when there is one.
 */
export interface PullHistory {
	target: string;
	max_pulls: number;
	max_age_secs?: number;
	entries: PullEntry[];
	next?: number;
}

interface ReferrersPage {
	referrers: ReferrerInfo[];
	next?: string;
}

export interface UploadEntry {
	uuid: string;
	size: number;
	started_at: string;
}

export type SortOrder = 'asc' | 'desc';
export type RevisionSort = 'tag' | 'digest';

/** Rows the UI asks a listing for at a time. */
export const PAGE = 150;

interface Paged {
	total: number;
	next?: number;
}

export interface RepositoryInfo {
	name: string;
	namespace_count: number;
	pull_through_cache: boolean;
	upstream_urls: string[];
	immutable_tags: boolean;
}

/** The counts are absent when the registry is configured not to compute them. */
interface NamespaceInfo {
	name: string;
	tag_count?: number;
	manifest_count?: number;
	upload_count?: number;
}

export interface RepositoriesResponse extends Paged {
	repositories: RepositoryInfo[];
}

export interface NamespacesResponse extends Paged {
	repository: string;
	namespaces: NamespaceInfo[];
	pull_through_cache: boolean;
	upstream_urls: string[];
	immutable_tags: boolean;
	immutable_tags_exclusions: string[];
}

/** `total` counts the top-level revisions; `manifests` also holds what each one holds. */
export interface RevisionsResponse extends Paged {
	name: string;
	manifests: ManifestEntry[];
	/** The tags of each tagged parent the entries name, by parent digest. */
	parent_tags?: Record<string, string[]>;
}

export interface UploadsResponse extends Paged {
	name: string;
	uploads: UploadEntry[];
}

export interface JobEntry {
	storage_key: string;
	id: string;
	kind: string;
	lock_key: string;
	attempts: number;
	max_attempts: number;
	created_at: string;
	not_before: string;
}

export interface FailedJobEntry {
	storage_key: string;
	id: string;
	kind: string;
	lock_key: string;
	attempts: number;
	max_attempts: number;
	created_at: string;
	failed_at: string;
	last_error: string;
}

export interface JobsResponse {
	jobs: JobEntry[];
	next?: string;
}

export interface FailedJobsResponse {
	failed: FailedJobEntry[];
	next?: string;
}

type JobState = 'pending' | 'failed';

export type JobQueue = 'cache' | 'replication' | 'scan' | 'index';
export const JOB_QUEUES: JobQueue[] = ['cache', 'replication', 'scan', 'index'];

const MANIFEST_ACCEPT_HEADER = [
	'application/vnd.oci.image.manifest.v1+json',
	'application/vnd.docker.distribution.manifest.v2+json',
	'application/vnd.oci.image.index.v1+json',
	'application/vnd.docker.distribution.manifest.list.v2+json'
].join(', ');

export interface FetchResult<T> {
	data: T | null;
	error: string | null;
}

/**
 * A registry request carrying the signed-in user's bearer, if any. A refusal
 * starts sign-in rather than surfacing as a bare 401, so a private registry
 * asks for credentials on its own.
 */
export async function authedFetch(url: string, options?: RequestInit): Promise<Response> {
	const response = await fetch(url, {
		...options,
		headers: { ...options?.headers, ...authHeaders() }
	});
	if (response.status === 401) {
		await signInOnUnauthorized();
	}
	return response;
}

/** What went wrong: the status, then the registry's own words when it gives some. */
async function failure(response: Response): Promise<string> {
	const body = await response.json().catch(() => null);
	const message = body?.errors?.[0]?.message;
	return `HTTP ${response.status}${typeof message === 'string' && message ? `: ${message}` : ''}`;
}

async function fetchJson<T>(url: string, options?: RequestInit): Promise<FetchResult<T>> {
	try {
		const response = await authedFetch(url, options);
		if (!response.ok) {
			return { data: null, error: await failure(response) };
		}
		const data: T = await response.json();
		return { data, error: null };
	} catch (e) {
		return { data: null, error: e instanceof Error ? e.message : 'Request failed' };
	}
}

async function send(url: string, method: 'DELETE' | 'POST'): Promise<string | null> {
	try {
		const response = await authedFetch(url, { method });
		return response.ok ? null : await failure(response);
	} catch (e) {
		return e instanceof Error ? e.message : method === 'DELETE' ? 'Delete failed' : 'Request failed';
	}
}

export async function fetchRepositories(
	order: SortOrder,
	filter: string,
	offset: number,
	n: number
): Promise<FetchResult<RepositoriesResponse>> {
	const params = new URLSearchParams({ order, filter, offset: String(offset), n: String(n) });
	return fetchJson<RepositoriesResponse>(`/v2/_angos/repositories/list?${params}`);
}

/** The repository names this page load read. They change only with the
 * configuration or the session, and signing in or out reloads the page. */
let repositoryNames: Promise<FetchResult<string[]>> | null = null;

/** Every repository's name, which a browse path resolves against: read once
 * per page load, or again when `fresh`. A failed read is not kept. */
export function fetchRepositoryNames(fresh = false): Promise<FetchResult<string[]>> {
	if (fresh || repositoryNames === null) {
		repositoryNames = readRepositoryNames().then((result) => {
			if (!result.data) repositoryNames = null;
			return result;
		});
	}
	return repositoryNames;
}

async function readRepositoryNames(): Promise<FetchResult<string[]>> {
	const names: string[] = [];
	let offset: number | undefined = 0;
	while (offset !== undefined) {
		const result = await fetchRepositories('asc', '', offset, PAGE);
		if (!result.data) {
			return { data: null, error: result.error };
		}
		names.push(...result.data.repositories.map((repository) => repository.name));
		offset = result.data.next;
	}
	return { data: names, error: null };
}

/** The namespaces nested below `under`, which lies in `repository`. */
export async function fetchNamespaces(
	repository: string,
	under: string,
	order: SortOrder,
	filter: string,
	offset: number,
	n: number
): Promise<FetchResult<NamespacesResponse>> {
	const params = new URLSearchParams({
		repository,
		under,
		order,
		filter,
		offset: String(offset),
		n: String(n)
	});
	return fetchJson<NamespacesResponse>(`/v2/_angos/namespaces/list?${params}`);
}

export async function fetchRevisions(
	namespace: string,
	sort: RevisionSort,
	order: SortOrder,
	filter: string,
	offset: number,
	n: number
): Promise<FetchResult<RevisionsResponse>> {
	const params = new URLSearchParams({ sort, order, filter, offset: String(offset), n: String(n) });
	return fetchJson<RevisionsResponse>(`/v2/${namespace}/_angos/revisions/list?${params}`);
}

export async function fetchRevision(
	namespace: string,
	digest: string
): Promise<FetchResult<RevisionsResponse>> {
	return fetchJson<RevisionsResponse>(`/v2/${namespace}/_angos/revisions/list?digest=${digest}`);
}

// The registry keys pull records by the reference they were pulled through, so
// the target is queried as it was addressed; the endpoint takes exactly one of
// a digest and a tag.
export async function fetchPullHistory(
	namespace: string,
	target: string,
	offset = 0
): Promise<FetchResult<PullHistory>> {
	const param = isDigest(target) ? 'digest' : 'tag';
	return fetchJson<PullHistory>(
		`/v2/${namespace}/_angos/pulls/list?${param}=${encodeURIComponent(target)}&offset=${offset}`
	);
}

export async function fetchUploads(
	namespace: string,
	offset: number,
	n: number
): Promise<FetchResult<UploadsResponse>> {
	return fetchJson<UploadsResponse>(
		`/v2/${namespace}/_angos/uploads/list?offset=${offset}&n=${n}`
	);
}

function jobsQuery(queue: JobQueue, n: number, after?: string): string {
	const params = new URLSearchParams({ queue, n: String(n) });
	if (after) {
		params.set('after', after);
	}
	return params.toString();
}

export async function fetchJobs(
	queue: JobQueue,
	n: number,
	after?: string
): Promise<FetchResult<JobsResponse>> {
	return fetchJson<JobsResponse>(`/v2/_angos/jobs/list?${jobsQuery(queue, n, after)}`);
}

export async function fetchFailedJobs(
	queue: JobQueue,
	n: number,
	after?: string
): Promise<FetchResult<FailedJobsResponse>> {
	return fetchJson<FailedJobsResponse>(`/v2/_angos/jobs/failed?${jobsQuery(queue, n, after)}`);
}

export async function retryJob(queue: JobQueue, storageKey: string): Promise<string | null> {
	return send(`/v2/_angos/jobs/failed?queue=${queue}&key=${encodeURIComponent(storageKey)}`, 'POST');
}

export async function deleteJob(
	queue: JobQueue,
	state: JobState,
	storageKey: string
): Promise<string | null> {
	return send(`/v2/_angos/jobs/${state}?queue=${queue}&key=${encodeURIComponent(storageKey)}`, 'DELETE');
}

export interface ManifestResult {
	manifest: Manifest | null;
	digest: string | null;
	error: string | null;
}

export async function fetchManifest(namespace: string, reference: string): Promise<ManifestResult> {
	try {
		const response = await authedFetch(`/v2/${namespace}/manifests/${reference}`, {
			headers: { 'Accept': MANIFEST_ACCEPT_HEADER, 'X-Angos-No-Redirect': '1' }
		});
		if (!response.ok) {
			return { manifest: null, digest: null, error: await failure(response) };
		}
		const digest = response.headers.get('Docker-Content-Digest');
		const manifest: Manifest = await response.json();
		return { manifest, digest, error: null };
	} catch (e) {
		return { manifest: null, digest: null, error: e instanceof Error ? e.message : 'Request failed' };
	}
}

// The `last` cursor of a `Link: <...>; rel="next"` header, absent when the
// listing is exhausted and no such header is sent. The target is resolved
// against the request's own URL, since the registry advertises it as a path.
function nextCursor(response: Response): string | undefined {
	const target = response.headers.get('Link')?.match(/<([^>]*)>/)?.[1];
	if (!target) return undefined;
	return new URL(target, response.url).searchParams.get('last') ?? undefined;
}

// One page of a subject's referrers, resuming from `last` when given. The
// registry sizes the page; the endpoint takes no page-size parameter.
export async function fetchReferrers(
	namespace: string,
	digest: string,
	last?: string
): Promise<FetchResult<ReferrersPage>> {
	const params = new URLSearchParams(last ? { last } : {});
	try {
		const response = await authedFetch(`/v2/${namespace}/referrers/${digest}?${params}`);
		if (!response.ok) {
			return { data: null, error: await failure(response) };
		}
		const index: { manifests?: Descriptor[] } = await response.json();
		const referrers = (index.manifests ?? []).map(descriptor => ({
			digest: descriptor.digest,
			artifactType: descriptor.artifactType,
			annotations: descriptor.annotations
		}));
		return { data: { referrers, next: nextCursor(response) }, error: null };
	} catch (e) {
		return { data: null, error: e instanceof Error ? e.message : 'Request failed' };
	}
}

export async function deleteManifest(namespace: string, reference: string): Promise<string | null> {
	return send(`/v2/${namespace}/manifests/${reference}`, 'DELETE');
}

export async function cancelUpload(namespace: string, uuid: string): Promise<string | null> {
	return send(`/v2/${namespace}/blobs/uploads/${uuid}`, 'DELETE');
}

// A plain URL, followed by the browser rather than fetched, so it carries no
// bearer: a download works only where the policy allows `get-blob` anonymously.
// Fetching it with the header and handing over an object URL would lift that,
// at the cost of buffering the whole blob in memory.
export function blobUrl(namespace: string, digest: string): string {
	return `/v2/${namespace}/blobs/${digest}`;
}

// ---- Layer filesystems ----

export type LayerEntryKind = 'file' | 'dir' | 'symlink' | 'hardlink' | 'whiteout' | 'opaque' | 'other';

export interface LayerEntry {
	path: string;
	kind: LayerEntryKind;
	size: number;
	mode: number;
	uid: number;
	gid: number;
	mtime: number;
	link?: string;
	offset: number;
	/** Set on files; missing from a listing indexed before it existed. */
	content?: FileContent;
	/** The Linux capabilities its `security.capability` attribute permits. */
	capabilities?: string[];
}

export type SecretKind =
	| 'private-key'
	| 'aws-credentials'
	| 'registry-auth'
	| 'npm-token'
	| 'git-credentials'
	| 'netrc'
	| 'github-token'
	| 'gitlab-token'
	| 'slack-token'
	| 'stripe-key'
	| 'aws-access-key'
	| 'kubeconfig';

interface FileContent {
	sha256: string;
	sha512: string;
	mime_type: string;
	/** What the file's first bytes give away, in line order. */
	secrets?: Secret[];
}

/** A credential, and the line it is on from 1. */
export interface Secret {
	kind: SecretKind;
	line: number;
}

export interface LayerListing {
	/** An older version indexed it; the registry is indexing the layer again. */
	refreshing: boolean;
	compressed: boolean;
	uncompressed_size: number;
	entries: LayerEntry[];
}

interface LayerEntriesResult {
	listing: LayerListing | null;
	/** The registry is indexing the layer; ask again shortly. */
	pending: boolean;
	error: string | null;
}

export async function fetchLayerEntries(namespace: string, digest: string): Promise<LayerEntriesResult> {
	try {
		const response = await authedFetch(`/v2/${namespace}/_angos/layers/${digest}/entries`);
		if (response.status === 202) {
			return { listing: null, pending: true, error: null };
		}
		if (!response.ok) {
			return { listing: null, pending: false, error: await failure(response) };
		}
		return { listing: await response.json(), pending: false, error: null };
	} catch (e) {
		return { listing: null, pending: false, error: e instanceof Error ? e.message : 'Request failed' };
	}
}

/** What `file` would say of an ELF binary, and the libraries it needs. */
interface ElfDetails {
	type: string;
	machine: string;
	bits: number;
	endian: string;
	entry: string;
	/** The dynamic loader it names, absent for a static binary or a shared object. */
	interpreter: string | null;
	dynamic: boolean;
	needed: string[];
	/** The name a shared library answers to. */
	soname: string | null;
	build_id: string | null;
	/** How much of the relocations turn read-only once loaded. */
	relro: 'full' | 'partial' | 'none';
	executable_stack: boolean;
}

/** A PEM block: a certificate decoded, anything else by its label alone. */
interface PemBlock {
	label: string;
	certificate?: Certificate;
}

interface Certificate {
	subject: string;
	issuer: string;
	not_before: string;
	not_after: string;
	/** The DNS names and IPv4 addresses the certificate is for. */
	names: string[];
}

/** What a file holds once the registry decodes it. */
export interface LayerFileDetails {
	elf?: ElfDetails;
	certificates?: PemBlock[];
}

export function fetchLayerFileDetails(
	namespace: string,
	digest: string,
	path: string
): Promise<FetchResult<LayerFileDetails>> {
	return fetchJson(`/v2/${namespace}/_angos/layers/${digest}/details?${new URLSearchParams({ path })}`);
}

// Carries no bearer either, for the reason `blobUrl` gives.
export function layerFileUrl(namespace: string, digest: string, path: string, download = false): string {
	const query = new URLSearchParams({ path });
	if (download) query.set('download', '1');
	return `/v2/${namespace}/_angos/layers/${digest}/file?${query}`;
}

// A blob body as JSON, served by the registry itself rather than by a
// presigned redirect the browser could not read across origins.
export function fetchBlobJson<T>(namespace: string, digest: string): Promise<FetchResult<T>> {
	return fetchJson<T>(blobUrl(namespace, digest), { headers: { 'X-Angos-No-Redirect': '1' } });
}
