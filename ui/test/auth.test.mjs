// Automatic sign-in on a 401. `auth.svelte` imports `$app/navigation`, which
// only SvelteKit provides, and `config.svelte`, stubbed so a test decides when
// the configuration has loaded. `$state` is the identity outside Svelte.
import { register } from 'node:module';
import { test } from 'node:test';
import assert from 'node:assert/strict';

register(
	'data:text/javascript,' +
		encodeURIComponent(
			`const stubs = {
				'$app/navigation': 'export const goto = async () => {};',
				'./config.svelte': 'export const loadConfig = async () => { globalThis.configLoaded = true; };' +
					'export const getOidcConfig = () => globalThis.configLoaded ? { issuer: "https://idp.test", client_id: "ui", scopes: "openid" } : null;'
			};
			export const resolve = (specifier, context, next) => specifier in stubs
				? { url: 'data:text/javascript,' + encodeURIComponent(stubs[specifier]), shortCircuit: true }
				: next(specifier, context);`
		)
);
globalThis.$state = (value) => value;
globalThis.sessionStorage = { getItem: () => null, setItem: () => {}, removeItem: () => {} };
globalThis.fetch = async () =>
	Response.json({ authorization_endpoint: 'https://idp.test/authorize', token_endpoint: 'https://idp.test/token' });

/** The redirects to the provider a fresh page load at `search` makes on a 401. */
async function redirectsOnUnauthorized(search, configLoaded) {
	const assigned = [];
	globalThis.location = { search, href: `https://registry.test/${search}`, origin: 'https://registry.test', assign: (url) => assigned.push(url) };
	globalThis.configLoaded = configLoaded;
	const { signInOnUnauthorized } = await import(`../src/lib/auth.svelte.ts?${search}`);
	await signInOnUnauthorized();
	return assigned;
}

test('a 401 before the configuration loads still starts sign-in', async () => {
	const assigned = await redirectsOnUnauthorized('', false);
	assert.equal(assigned.length, 1);
	assert.ok(assigned[0].startsWith('https://idp.test/authorize?'));
});

test('a 401 on the provider redirect leaves its code exchange alone', async () => {
	assert.deepEqual(await redirectsOnUnauthorized('?code=abc&state=xyz', true), []);
	assert.deepEqual(await redirectsOnUnauthorized('?error=access_denied', true), []);
});
