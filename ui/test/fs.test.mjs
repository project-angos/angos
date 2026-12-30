// `utils.ts` imports `$app/paths`, which only SvelteKit provides, so it is stubbed.
import { register } from 'node:module';
import { test } from 'node:test';
import assert from 'node:assert/strict';

register(
	'data:text/javascript,' +
		encodeURIComponent(
			`export const resolve = (specifier, context, next) => specifier === '$app/paths'
				? { url: 'data:text/javascript,export const resolve = (path) => "/" + path;', shortCircuit: true }
				: next(specifier, context);`
		)
);
const {
	buildTreeRows,
	describeDelete,
	explainError,
	formatMode,
	formatRelative,
	fsDuplicates,
	fsRisks,
	fsRows,
	groupFindings,
	imageReference,
	matchesFilter,
	mergeLayers,
	parseSarif,
	pullCommand,
	withQuery,
	worstFinding
} = await import('../src/lib/utils.ts');

const entry = (path, kind, size = 0, sha256) => ({
	path,
	kind,
	size,
	mode: 0o644,
	uid: 0,
	gid: 0,
	mtime: 0,
	offset: 0,
	...(sha256 && { content: { sha256, sha512: '', mime_type: 'text/plain' } })
});
const layer = (...entries) => ({ compressed: false, uncompressed_size: 0, entries });

const tree = mergeLayers([
	layer(
		entry('app', 'dir'),
		entry('app/a', 'file', 100, 'A'),
		entry('app/b', 'file', 200, 'B'),
		entry('etc/key', 'file', 50, 'K'),
		entry('cache', 'dir'),
		entry('cache/x', 'file', 30, 'X'),
		entry('lib', 'dir'),
		entry('lib/y', 'file', 40, 'Y'),
		entry('empty', 'file', 0, 'E')
	),
	layer(
		entry('app/a', 'file', 100, 'A'),
		entry('app/b', 'file', 210, 'B2'),
		entry('etc/key', 'whiteout'),
		entry('cache', 'opaque'),
		entry('lib', 'file', 5, 'L'),
		entry('copy1', 'file', 70, 'C')
	),
	layer(entry('app', 'dir'), entry('copy2', 'file', 70, 'C'), entry('copy3', 'file', 70, 'C'))
]);

test('a later layer wastes the bytes it overwrites or removes, largest first', () => {
	assert.deepEqual(
		tree.wasted.map((waste) => [waste.node.path, waste.size, waste.node.layer, waste.by, waste.change]),
		[
			['app/b', 200, 0, 1, 'replaced'],
			['app/a', 100, 0, 1, 'unchanged'],
			['etc/key', 50, 0, 1, 'removed'],
			['lib/y', 40, 0, 1, 'removed'],
			['cache/x', 30, 0, 1, 'removed']
		]
	);
});

test('the tree rows open what was expanded, and a filter keeps a match with the folders above it', () => {
	const row = ({ node, depth, guides, hasNext, open }) => [node.path, depth, guides.join(), hasNext, open];
	const none = { layers: new Set(), text: '' };
	assert.deepEqual(fsRows(tree.root, new Set(['app']), none).map(row), [
		['app', 0, '', true, true],
		['app/a', 1, 'true', true, false],
		['app/b', 1, 'true', false, false],
		['cache', 0, '', true, false],
		['etc', 0, '', true, false],
		['copy1', 0, '', true, false],
		['copy2', 0, '', true, false],
		['copy3', 0, '', true, false],
		['empty', 0, '', true, false],
		['lib', 0, '', false, false]
	]);
	// The match's folder opens and stays, its sibling goes, and so does every unrelated top-level entry.
	assert.deepEqual(fsRows(tree.root, new Set(), { layers: new Set(), text: 'app/b' }).map(row), [
		['app', 0, '', false, true],
		['app/b', 1, 'false', false, false]
	]);
});

test('identical files group by digest, the most bytes spent on copies first', () => {
	assert.deepEqual(
		fsDuplicates(tree.root).map((set) => [set.size, set.nodes.map((node) => node.path)]),
		[[70, ['copy1', 'copy2', 'copy3']]]
	);
});

test('setuid, setgid, capable and world-writable entries are risky, a sticky folder is not', () => {
	const at = (path, kind, mode) => ({ ...entry(path, kind), mode });
	const risky = fsRisks(
		mergeLayers([
			layer(
				at('usr/bin/su', 'file', 0o4755),
				at('usr/bin/wall', 'file', 0o2755),
				{ ...at('usr/bin/ping', 'file', 0o755), capabilities: ['cap_net_raw'] },
				at('srv/drop', 'dir', 0o777),
				at('srv/drop/log', 'file', 0o666),
				at('tmp', 'dir', 0o1777),
				at('var/mail', 'dir', 0o2775),
				at('etc/passwd', 'file', 0o644)
			)
		]).root
	);
	assert.deepEqual(
		risky.map(({ node, risks }) => [node.path, risks]),
		[
			['srv/drop', ['world-writable']],
			['srv/drop/log', ['world-writable']],
			['usr/bin/ping', ['capabilities']],
			['usr/bin/su', ['setuid']],
			['usr/bin/wall', ['setgid']]
		]
	);
	assert.equal(formatMode(0o4755), 'rwsr-xr-x');
	assert.equal(formatMode(0o2644), 'rw-r-Sr--');
	assert.equal(formatMode(0o1777), 'rwxrwxrwt');
});

test('a digest of any algorithm is pulled after an at, a tag after a colon', () => {
	assert.equal(imageReference('apps/web', 'sha512:abc'), 'apps/web@sha512:abc');
	assert.equal(imageReference('apps/web', 'v1'), 'apps/web:v1');
});

// The registry reads every marked word pair, so the badge and the table agree.
test('a severity stated after an unrelated marked word is still read', () => {
	const report = parseSarif({
		runs: [{ results: [{ ruleId: 'CVE-1', message: { text: 'A fix is available. Severity: HIGH' } }] }]
	});
	assert.equal(report.findings[0].severity, 'high');
});

test('a report links a finding to a web page only', () => {
	const helpUris = ['https://example.com/CVE-1', 'javascript:alert(1)', 42];
	const report = parseSarif({
		runs: [
			{
				tool: { driver: { rules: helpUris.map((helpUri) => ({ helpUri })) } },
				results: helpUris.map((_, ruleIndex) => ({ ruleId: 'CVE-1', ruleIndex }))
			}
		]
	});
	assert.deepEqual(
		report.findings.map((finding) => finding.url),
		['https://example.com/CVE-1', undefined, undefined]
	);
});

test('the listing nests children by platform, then referrers, and keeps a self-referencing manifest', () => {
	const amd64 = { os: 'linux', architecture: 'amd64' };
	const arm64 = { os: 'linux', architecture: 'arm64' };
	const row = ({ digest, kind, platform, attestationType, hasNext, canExpand, children }) => [
		digest,
		kind,
		platform?.architecture ?? attestationType,
		hasNext,
		canExpand,
		children.map(row)
	];
	const rows = buildTreeRows([
		{ digest: 'arm', tags: [], parents: [{ digest: 'index', platform: arm64 }] },
		{
			digest: 'index',
			tags: ['v1'],
			referrers: [{ digest: 'provenance', artifactType: 'application/vnd.in-toto+json' }]
		},
		{
			digest: 'amd',
			tags: [],
			parents: [{ digest: 'index', platform: amd64 }],
			referrers: [
				{ digest: 'sbom', artifactType: 'text/spdx' },
				{ digest: 'signature', artifactType: 'application/vnd.cncf.notary.signature' }
			]
		},
		{ digest: 'provenance', tags: [] },
		{ digest: 'sbom', tags: [] },
		{ digest: 'signature', tags: [] },
		{ digest: 'self', tags: [], parents: [{ digest: 'self' }], referrers: [{ digest: 'self' }] }
	]);
	assert.deepEqual(rows.map(row), [
		[
			'index',
			'root',
			undefined,
			false,
			true,
			[
				[
					'amd',
					'child',
					'amd64',
					true,
					true,
					[
						['sbom', 'referrer', 'sbom', true, false, []],
						['signature', 'referrer', 'signature', false, false, []]
					]
				],
				['arm', 'child', 'arm64', true, false, []],
				['provenance', 'attestation', 'slsa', false, false, []]
			]
		],
		['self', 'root', undefined, false, false, []]
	]);
});

test('a delete names what goes, tags and attachments included, and what stays', () => {
	const digest = (c) => `sha256:${c.repeat(64)}`;
	const manifests = [
		{ digest: digest('1'), tags: ['v1', 'latest'] },
		{ digest: digest('2'), tags: [], parents: [{ digest: digest('1') }], referrers: [{ digest: digest('5') }] },
		// Another index still names it.
		{ digest: digest('3'), tags: [], parents: [{ digest: digest('1') }, { digest: digest('4') }] },
		{ digest: digest('4'), tags: ['v2'] },
		{ digest: digest('5'), tags: [] }
	];
	assert.deepEqual(describeDelete(manifests, [digest('1')]), {
		removes: [
			'The manifest sha256:111111111111',
			'The tags v1, latest',
			'1 platform image',
			'1 attachment, such as signatures, SBOMs and scan reports'
		],
		keeps: ['1 platform image still in use elsewhere or tagged']
	});
	assert.deepEqual(describeDelete(manifests, [digest('1')], new Set([digest('2')])).keeps, [
		'1 item you unticked, and anything attached to it',
		'1 platform image still in use elsewhere or tagged'
	]);
});

test('the pull command names the tool that reads what the manifest holds', () => {
	const command = (reference, manifest) => pullCommand('reg:5000', 'apps/web', reference, manifest);
	const image = { layers: [{ mediaType: 'application/vnd.oci.image.layer.v1.tar+gzip' }] };
	const chart = { config: { mediaType: 'application/vnd.cncf.helm.config.v1+json' }, layers: [] };
	assert.equal(command('v1', image), 'docker pull reg:5000/apps/web:v1');
	assert.equal(command('sha256:ab', { manifests: [] }), 'docker pull reg:5000/apps/web@sha256:ab');
	assert.equal(command('1.0', chart), 'helm pull oci://reg:5000/apps/web --version 1.0');
	assert.equal(command('v1', { artifactType: 'text/x', ...image }), 'oras pull reg:5000/apps/web:v1');
});

test('one row per vulnerability, and the worst severity over an index is not a sum', () => {
	const finding = (id, severity, pkg) => ({ id, severity, description: '', pkg });
	const groups = groupFindings([
		finding('CVE-1', 'high', 'musl'),
		finding('CVE-1', 'high', 'musl-utils'),
		finding('CVE-2', 'low', 'tar')
	]);
	assert.deepEqual(
		groups.map(({ id, packages }) => [id, packages.map(({ name }) => name)]),
		[
			['CVE-1', ['musl', 'musl-utils']],
			['CVE-2', ['tar']]
		]
	);
	const counts = (high, low) => ({ counts: { critical: 0, high, medium: 0, low, unknown: 0 } });
	assert.deepEqual(worstFinding([counts(2, 9), counts(3, 0)]), { severity: 'high', count: 3 });
	assert.equal(worstFinding([counts(0, 0)]), null);
});

test('a filter ignores case, lives in the query, and leaves the rest of the address alone', () => {
	assert.ok(matchesFilter('NGINX', undefined, 'library/nginx'));
	assert.ok(!matchesFilter('redis', undefined, 'library/nginx'));
	const url = new URL('https://reg/apps?order=desc&q=old#filesystem/etc');
	assert.equal(withQuery(url, { q: 'a b' }), '/apps?order=desc&q=a+b#filesystem/etc');
	assert.equal(withQuery(url, { q: '', order: '' }), '/apps#filesystem/etc');
});

test('a time under a minute old is just now', () => {
	const now = Date.parse('2026-01-01T12:00:00Z');
	assert.equal(formatRelative('2026-01-01T11:59:30Z', now), 'just now');
	assert.equal(formatRelative('2026-01-01T12:00:30Z', now), 'just now');
	assert.equal(formatRelative('2026-01-01T09:30:00Z', now), '2 hours ago');
});

test('an error offers a retry only where one may help', () => {
	const retry = (error) => explainError(error).retry;
	assert.ok(retry('Failed to fetch') && retry('HTTP 503: down') && retry('HTTP 401'));
	assert.ok(!retry('HTTP 403') && !retry('HTTP 404') && !retry('HTTP 400'));
});
