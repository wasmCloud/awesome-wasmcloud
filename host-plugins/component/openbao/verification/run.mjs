#!/usr/bin/env node
// Real servers, real Wasm source plugin, and the native secrets broker.
import { execFileSync, spawn } from 'node:child_process';
import { mkdtemp, mkdir, readFile, writeFile, copyFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { buildComponents } from '../../../../tests/component-build.mjs';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const images = {
  OPENBAO_ADDR: 'openbao/openbao:2.4.1@sha256:597f62847dd382382056a1d6704d50465908c2040038c4611832a23269a67112',
  VAULT_ADDR: 'hashicorp/vault:1.21.1@sha256:f4e2687b72858a9e2160c344c9fa1ef74c07f21a89a8c00534ab64d3f187b927',
};
function docker(args) {
  return execFileSync('docker', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'], timeout: 180_000 }).trim();
}
function run(command, args, env) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { env, stdio: 'inherit' });
    child.once('error', reject);
    child.once('exit', code => code === 0 ? resolve() : reject(new Error(`${command} exited ${code}`)));
  });
}
async function main() {
  const { values } = parseArgs({ options: {
    'runtime-source': { type: 'string' }, 'target-dir': { type: 'string' },
    'skip-build': { type: 'boolean', default: false },
    offline: { type: 'boolean', default: false }, help: { type: 'boolean', default: false },
  } });
  if (values.help) {
    console.log('node verification/run.mjs --runtime-source <wasmCloud checkout> [--target-dir <cache>] [--skip-build] [--offline]');
    return;
  }
  if (!values['runtime-source']) throw new Error('--runtime-source is required (see README for tested revision)');
  const runtime = resolve(values['runtime-source'], 'crates/wash-runtime');
  const contract = await readFile(resolve(values['runtime-source'], 'wit/host/wit/secret-source.wit'), 'utf8');
  if (!contract.includes('package wasmcloud:host@0.1.7;') || !contract.includes('owner: option<workload-owner>')) {
    throw new Error('runtime must support the owner-aware wasmcloud:host@0.1.7 contract');
  }
  const env = { ...process.env, OPENBAO_EXAMPLE_ROOT: root };
  if (values.offline) env.CARGO_NET_OFFLINE = 'true';
  if (values['target-dir']) env.CARGO_TARGET_DIR = resolve(values['target-dir']);
  if (!values['skip-build']) buildComponents([root, join(root, 'example')], env);
  const harness = await mkdtemp(join(tmpdir(), 'openbao-verification-'));
  const containers = [];
  try {
    for (const [key, image] of Object.entries(images)) {
      const id = docker(['run', '--rm', '-d', '-p', '127.0.0.1::8200',
        '-e', 'BAO_DEV_ROOT_TOKEN_ID=fixture-root', '-e', 'VAULT_DEV_ROOT_TOKEN_ID=fixture-root',
        image, 'server', '-dev', '-dev-listen-address=0.0.0.0:8200']);
      containers.push(id);
      const port = docker(['port', id, '8200/tcp']).split(':').at(-1);
      env[key] = `http://127.0.0.1:${port}`;
      let ready = false;
      for (let attempt = 0; attempt < 100; attempt++) {
        try { ready = (await fetch(`${env[key]}/v1/sys/health`, { signal: AbortSignal.timeout(1000) })).ok; } catch {}
        if (ready) break;
        await new Promise(resolve => setTimeout(resolve, 100));
      }
      if (!ready) throw new Error(`${key} did not become healthy`);
    }
    await mkdir(join(harness, 'src'));
    const manifest = (await readFile(join(root, 'verification/Cargo.toml.template'), 'utf8'))
      .replace('__RUNTIME_PATH__', JSON.stringify(runtime));
    await writeFile(join(harness, 'Cargo.toml'), manifest);
    await copyFile(join(root, 'verification/harness.rs'), join(harness, 'src/lib.rs'));
    await copyFile(join(root, 'verification/Cargo.lock'), join(harness, 'Cargo.lock'));
    await run('cargo', ['test', '--locked', '--manifest-path', join(harness, 'Cargo.toml'), '--', '--nocapture'], env);
  } finally {
    // Attempt every cleanup even if one container has already exited.
    for (const id of containers.reverse()) {
      try { docker(['rm', '-f', id]); }
      catch (error) {
        console.error(`Container cleanup failed: ${error.message}`);
        process.exitCode = 1;
      }
    }
    await rm(harness, { recursive: true, force: true });
  }
}
main().catch(error => { console.error(error.message); process.exitCode = 1; });
