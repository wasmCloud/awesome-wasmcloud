import assert from 'node:assert/strict';
import { test } from 'node:test';
import { classify, probe, releaseTag, sha256 } from './publish-artifact.mjs';

const sha = 'a'.repeat(40);
const digest = sha256('wasm');
const manifest = { layers: [{ digest }] };
const repository = 'wasmcloud/interfaces/example/weather';

test('component tags select only their named release and match its Cargo version', () => {
  assert.equal(releaseTag('weather', '0.8.0', 'refs/tags/weather-v0.8.0', sha), '0.8.0');
  assert.equal(releaseTag('queue', '1.2.0', 'refs/tags/weather-v0.8.0', sha), null);
  assert.equal(releaseTag('weather', '0.8.0', 'refs/heads/main', sha), `sha-${sha}`);
  assert.equal(releaseTag('weather', '2.5.0', 'refs/heads/main', sha, true), '2.5.0');
  assert.throws(() => releaseTag('weather', '0.9.0', 'refs/tags/weather-v0.8.0', sha));
  assert.throws(() => releaseTag('weather', '0.8.0', 'refs/heads/feature', sha));
  assert.throws(() => releaseTag('weather', '0.8.0', 'refs/heads/main', 'bad-sha'));
});

test('release names containing -v do not collide with another component prefix', () => {
  for (const name of ['weather-view', 'weather-v2']) {
    const ref = `refs/tags/${name}-v0.8.0`;
    assert.equal(releaseTag('weather', '0.8.0', ref, sha), null);
    assert.equal(releaseTag(name, '0.8.0', ref, sha), '0.8.0');
    assert.throws(() => releaseTag(name, '0.9.0', ref, sha), /Cargo package version/);
  }
  assert.equal(releaseTag('weather', '1.0.0-rc-v2.3.4', 'refs/tags/weather-v1.0.0-rc-v2.3.4', sha), '1.0.0-rc-v2.3.4');
  assert.throws(() => releaseTag('weather', '0.8.0', 'refs/tags/weather-vnext', sha), /name.*version/);
});

test('only absent or identical artifacts can be published without a version change', () => {
  assert.equal(classify(404), 'push');
  assert.equal(classify(200, manifest, digest), 'attest');
  assert.equal(classify(200, manifest, sha256('other')), 'different');
  for (const status of [401, 403, 429, 500, 503]) assert.throws(() => classify(status));
  for (const bad of [{}, { layers: [] }, { layers: [{ digest: 'invalid' }] }, { layers: [manifest.layers[0], manifest.layers[0]] }]) assert.throws(() => classify(200, bad, digest));
});

test('anonymous checks send no credentials and hash the actual manifest', async () => {
  const requests = [];
  const raw = JSON.stringify(manifest);
  const request = async (url, options) => {
    requests.push({ url, ...options });
    return requests.length === 1 ? new Response('{"token":"anonymous-token"}') : new Response(raw);
  };
  const result = await probe(repository, '2.5.0', { anonymous: true, request });
  assert.equal(result.digest, sha256(raw));
  assert.equal(requests[0].headers.Authorization, undefined);
  assert.equal(requests[1].headers.Authorization, 'Bearer anonymous-token');
  assert.equal(requests[0].redirect, 'error');
  assert.ok(requests[0].signal);
});

test('failed registry checks never authorize an overwrite', async () => {
  for (const status of [401, 403, 404, 503]) {
    await assert.rejects(probe(repository, '2.5.0', { anonymous: true,
      request: async () => new Response('', { status }) }), /token request failed/);
  }
  await assert.rejects(probe('../bad', '2.5.0', { anonymous: true }), /Invalid registry/);
  await assert.rejects(probe(repository, 'tag\n', { anonymous: true }), /Invalid registry/);
});

test('first publication requires authenticated confirmation that the package is absent', async () => {
  for (const status of [200, 401, 403, 429, 503]) {
    let count = 0;
    const request = async () => new Response('', { status: ++count === 1 ? 403 : status });
    await assert.rejects(probe(repository, '2.5.0', { user: 'publisher', credential: 'test-only', request }), /Cannot confirm package absence/);
  }
  const requests = [];
  const request = async (url, options) => {
    requests.push({ url, ...options });
    return new Response('', { status: requests.length === 1 ? 403 : 404 });
  };
  assert.deepEqual(await probe(repository, '2.5.0', { user: 'publisher', credential: 'test-only', request }), { status: 404 });
  assert.equal(requests[1].url, 'https://api.github.com/orgs/wasmcloud/packages/container/interfaces%2Fexample%2Fweather');
  assert.equal(requests[1].headers.Authorization, 'Bearer test-only');
  assert.equal(requests[1].redirect, 'error');
});
