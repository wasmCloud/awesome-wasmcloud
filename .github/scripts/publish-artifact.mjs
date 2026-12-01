import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs, promisify } from 'node:util';

const run = promisify(execFile);
export const sha256 = data => `sha256:${createHash('sha256').update(data).digest('hex')}`;
const digestPattern = /^sha256:[a-f0-9]{64}$/;

export function releaseTag(name, version, ref, sha, wit = false) {
  if (!/^[a-f0-9]{40}$/.test(sha) || !/^[a-z][a-z0-9-]*$/.test(name) || !/^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/.test(version)) throw new Error('Invalid artifact identity');
  if (ref === 'refs/heads/main') return wit ? version : `sha-${sha}`;
  if (!wit && ref.startsWith('refs/tags/')) {
    const release = /^refs\/tags\/([a-z][a-z0-9-]*)-v(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)$/.exec(ref);
    if (!release) throw new Error('Release tag must use <name>-v<version>');
    if (release[1] !== name) return null;
    if (release[2] !== version) throw new Error('Release tag must match the Cargo package version');
    return version;
  }
  throw new Error('Publication requires main or a matching component release tag');
}

export function classify(status, manifest, expected) {
  if (status === 404) return 'push';
  if (status !== 200) throw new Error(`Registry lookup failed (HTTP ${status})`);
  if (manifest?.layers?.length !== 1 || !digestPattern.test(manifest.layers[0]?.digest ?? '')) throw new Error('Unexpected registry manifest');
  return manifest.layers[0].digest === expected ? 'attest' : 'different';
}

export async function probe(repository, tag, { anonymous = false, request = fetch,
  user = process.env.GITHUB_ACTOR, credential = process.env.REGISTRY_TOKEN } = {}) {
  if (!/^wasmcloud\/[a-z0-9/-]+$/.test(repository) || !/^[A-Za-z0-9_.:-]+$/.test(tag)) throw new Error('Invalid registry reference');
  if (!anonymous && (!user || !credential)) throw new Error('Publication requires registry credentials');
  const auth = await request(`https://ghcr.io/token?service=ghcr.io&scope=repository:${repository}:pull`, {
    headers: anonymous ? {} : { Authorization: `Basic ${Buffer.from(`${user}:${credential}`).toString('base64')}` },
    signal: AbortSignal.timeout(30_000), redirect: 'error',
  });
  if (!auth.ok) {
    if (!anonymous && [403, 404].includes(auth.status)) {
      const pkg = encodeURIComponent(repository.slice('wasmcloud/'.length));
      const existing = await request(`https://api.github.com/orgs/wasmcloud/packages/container/${pkg}`, {
        headers: { Authorization: `Bearer ${credential}`, Accept: 'application/vnd.github+json' },
        signal: AbortSignal.timeout(30_000), redirect: 'error',
      });
      if (existing.status === 404) return { status: 404 };
      throw new Error(`Cannot confirm package absence (GitHub HTTP ${existing.status})`);
    }
    throw Object.assign(new Error(`GHCR token request failed (HTTP ${auth.status})`), { tokenStatus: auth.status });
  }
  const token = (await auth.json()).token;
  if (typeof token !== 'string' || !token) throw new Error('GHCR returned no registry token');
  const response = await request(`https://ghcr.io/v2/${repository}/manifests/${tag}`, {
    headers: { Authorization: `Bearer ${token}`, Accept: 'application/vnd.oci.image.manifest.v1+json' },
    signal: AbortSignal.timeout(30_000), redirect: 'error',
  });
  if (response.status !== 200) return { status: response.status };
  const raw = Buffer.from(await response.arrayBuffer());
  return { status: 200, manifest: JSON.parse(raw.toString()), digest: sha256(raw) };
}

async function compare(image, result, local, wit, anonymous) {
  const temp = mkdtempSync(join(tmpdir(), 'artifact-pull-'));
  try {
    const pulled = join(temp, 'artifact.wasm');
    await run('wash', ['oci', 'pull', `${image}@${result.digest}`, pulled], {
      env: anonymous ? { ...process.env, DOCKER_CONFIG: temp } : process.env, timeout: 120_000,
    });
    if (sha256(readFileSync(pulled)) !== result.manifest.layers[0].digest) throw new Error('Pulled bytes differ from the manifest');
    const content = async file => wit ? (await run('wasm-tools', ['component', 'wit', file], { maxBuffer: 8 << 20 })).stdout : sha256(readFileSync(file));
    if (await content(local) !== await content(pulled)) throw new Error('Published contents differ; bump the package version');
  } finally { rmSync(temp, { recursive: true, force: true }); }
}

function output(name, value) {
  console.log(`${name}=${value}`);
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `${name}=${value}\n`);
}

async function main() {
  const { positionals: [command, image, file, ...extra], values } = parseArgs({ allowPositionals: true, options: { wit: { type: 'boolean' }, name: { type: 'string' } } });
  if (!['check', 'push', 'verify'].includes(command) || !image?.startsWith('ghcr.io/') || !file || extra.length) throw new Error('Usage: publish-artifact.mjs <check|push|verify> <image> <file> [--wit] [--name component]');
  const { stdout } = await run('wasm-tools', ['metadata', 'show', '--json', file], { maxBuffer: 8 << 20 });
  const metadata = JSON.parse(stdout)?.component?.metadata;
  const version = metadata?.version;
  if (typeof version !== 'string' || !version) throw new Error('Artifact has no version metadata');
  const wit = values.wit ?? false;
  if (wit && metadata.name !== image.split('/').slice(-2).join(':')) throw new Error('WIT package identity does not match its registry repository');
  const tag = command === 'check' ? version : releaseTag(values.name ?? image.split('/').at(-1), version, process.env.GITHUB_REF ?? '', process.env.GITHUB_SHA ?? '', wit);
  if (tag === null) { output('attest', 'false'); console.log('Release tag names another component'); return; }
  let result;
  try { result = await probe(image.slice('ghcr.io/'.length), tag, { anonymous: command !== 'push' }); }
  catch (error) {
    if (command !== 'check' || ![401, 403, 404].includes(error.tokenStatus)) throw error;
    console.log('Package is not visible anonymously; publication will check with credentials'); return;
  }
  const action = classify(result.status, result.manifest, sha256(readFileSync(file)));
  if (command === 'verify') {
    if (action === 'push' || !digestPattern.test(process.env.DIGEST ?? '') || result.digest !== process.env.DIGEST) throw new Error('Published tag does not resolve to the expected digest');
    await compare(image, result, file, wit, true);
    console.log(`Verified anonymous pull: ${image}:${tag} (${result.digest})`); return;
  }
  if (action === 'different') {
    if (!wit) throw new Error('Published component differs; bump its Cargo version');
    await compare(image, result, file, true, command === 'check');
  }
  if (command === 'check') return;
  if (action === 'push') {
    const pushed = await run('wash', ['-o', 'json', 'oci', 'push', `${image}:${tag}`, file], { timeout: 120_000 });
    result.digest = JSON.parse(pushed.stdout).data?.digest;
  }
  if (!digestPattern.test(result.digest ?? '')) throw new Error('Publication returned no valid manifest digest');
  output('digest', result.digest);
  output('attest', String(action !== 'different'));
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try { await main(); }
  catch (error) { console.error(error.message); if (error.stderr || error.stdout) console.error(error.stderr || error.stdout); process.exitCode = 1; }
}
