import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fetchComponentWit, testComponent } from './build-artifact.mjs';
import { run } from './lib/artifacts.mjs';

test('crate-provided bindings do not require a WIT directory or a wash invocation', async () => {
  const cwd = mkdtempSync(join(tmpdir(), 'artifact-without-wit-'));
  try {
    await fetchComponentWit({}, cwd, async () => assert.fail('wash must not run without a WIT tree'));
  } finally { rmSync(cwd, { recursive: true, force: true }); }
});

test('component WIT fetching respects explicit settings and preserves failures', async () => {
  const cwd = mkdtempSync(join(tmpdir(), 'artifact-wit-config-'));
  const calls = [];
  const execute = async (command, args, options) => calls.push({ command, args, cwd: options.cwd });
  try {
    // A custom WIT directory is interpreted by wash's project configuration.
    await fetchComponentWit({ fetchWit: true }, cwd, execute);
    assert.deepEqual(calls, [{ command: 'wash', args: ['wit', 'fetch'], cwd }]);
    mkdirSync(join(cwd, 'wit'));
    await fetchComponentWit({ fetchWit: false }, cwd, execute);
    assert.equal(calls.length, 1);
    await fetchComponentWit({}, cwd, execute);
    assert.equal(calls.length, 2);
    await assert.rejects(fetchComponentWit({}, cwd, async () => { throw new Error('missing dependency'); }), /missing dependency/);
  } finally { rmSync(cwd, { recursive: true, force: true }); }
});

test('native tests run with Cargo Wasm defaults and crate-provided bindings', { timeout: 120_000 }, async () => {
  const cwd = mkdtempSync(join(tmpdir(), 'artifact-native-tests-'));
  const execute = (command, args, options) => run(command, args, {
    ...options, env: { ...process.env, CARGO_BUILD_TARGET: 'wasm32-wasip2' },
  });
  try {
    mkdirSync(join(cwd, 'src'));
    mkdirSync(join(cwd, '.cargo'));
    writeFileSync(join(cwd, 'Cargo.toml'), `[package]
name = "artifact-native-fixture"
version = "0.1.0"
edition = "2021"
[features]
extra = []
[workspace]
`);
    writeFileSync(join(cwd, '.cargo', 'config.toml'), '[build]\ntarget = "wasm32-wasip2"\n');
    writeFileSync(join(cwd, 'src', 'lib.rs'), `#[cfg(test)]
mod tests {
    #[test]
    fn runs_on_native_host() { assert!(!cfg!(target_arch = "wasm32")); }
    #[cfg(feature = "extra")]
    #[test]
    fn runs_with_requested_features() {}
}
`);
    await fetchComponentWit({}, cwd, async () => assert.fail('crate-only project must not fetch WIT'));
    await execute('cargo', ['generate-lockfile'], { cwd, timeout: 30_000 });
    const { stdout } = await testComponent(cwd, join(cwd, 'target'), ['--features', 'extra'], execute);
    assert.match(stdout, /2 passed; 0 failed/);
  } finally { rmSync(cwd, { recursive: true, force: true }); }
});

test('missing native target information fails before Cargo executes', async () => {
  await assert.rejects(testComponent('.', 'target', [], async (command) => {
    assert.equal(command, 'rustc');
    return { stdout: 'rustc version only\n' };
  }), /native host target/);
});
