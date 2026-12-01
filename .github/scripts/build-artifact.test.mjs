import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';
import { componentTarget, fetchComponentWit, run, testComponent } from './build-artifact.mjs';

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

test('Cargo target selection rejects ambiguous binaries and honors default-run', { timeout: 30_000 }, async () => {
  const cwd = mkdtempSync(join(tmpdir(), 'artifact-targets-'));
  const manifest = selection => `[package]\nname="artifact-targets"\nversion="0.1.0"\nedition="2021"\n${selection}\n[workspace]\n`;
  const metadata = async () => {
    const { stdout } = await run('cargo', ['metadata', '--locked', '--no-deps', '--format-version', '1'], { cwd });
    return JSON.parse(stdout).packages[0];
  };
  try {
    mkdirSync(join(cwd, 'src', 'bin'), { recursive: true });
    for (const name of ['admin-helper', 'weather']) writeFileSync(join(cwd, 'src', 'bin', `${name}.rs`), 'fn main() {}\n');
    writeFileSync(join(cwd, 'Cargo.toml'), manifest(''));
    await run('cargo', ['generate-lockfile'], { cwd });
    assert.throws(() => componentTarget(undefined), /no component/);
    const ambiguous = await metadata();
    assert.throws(() => componentTarget(ambiguous), /default-run/);
    writeFileSync(join(cwd, 'Cargo.toml'), manifest('default-run="weather"'));
    assert.deepEqual(componentTarget(await metadata()), { name: 'weather', args: ['--bin', 'weather'] });
    writeFileSync(join(cwd, 'Cargo.toml'), manifest(''));
    rmSync(join(cwd, 'src', 'bin', 'admin-helper.rs'));
    assert.deepEqual(componentTarget(await metadata()), { name: 'weather', args: ['--bin', 'weather'] });
    writeFileSync(join(cwd, 'src', 'bin', 'admin-helper.rs'), 'fn main() {}\n');
    writeFileSync(join(cwd, 'src', 'lib.rs'), 'pub fn library() {}\n');
    writeFileSync(join(cwd, 'Cargo.toml'), manifest('') + '\n[lib]\ncrate-type=["cdylib","rlib"]\n');
    assert.deepEqual(componentTarget(await metadata()), { name: 'artifact_targets', args: ['--lib'] });
  } finally { rmSync(cwd, { recursive: true, force: true }); }
});

test('a component builds through a symlink to its project directory', { timeout: 120_000 }, async () => {
  const root = mkdtempSync(join(tmpdir(), 'artifact-symlink-'));
  try {
    const source = join(root, 'source'), alias = join(root, 'alias'), output = join(root, 'component.wasm');
    mkdirSync(join(source, 'src'), { recursive: true });
    writeFileSync(join(source, 'Cargo.toml'), '[package]\nname="symlink-component"\nversion="0.1.0"\nedition="2021"\n[lib]\ncrate-type=["cdylib","rlib"]\n[workspace]\n');
    writeFileSync(join(source, 'src', 'lib.rs'), 'pub fn works() {}\n');
    await run('cargo', ['generate-lockfile'], { cwd: source });
    symlinkSync(source, alias, process.platform === 'win32' ? 'junction' : 'dir');
    await run(process.execPath, [fileURLToPath(new URL('./build-artifact.mjs', import.meta.url)), 'component', alias, output], {
      timeout: 120_000, env: { ...process.env, EXPECT: '' },
    });
    const { stdout } = await run('wasm-tools', ['metadata', 'show', '--json', output]);
    assert.equal(JSON.parse(stdout).component.metadata.version, '0.1.0');
  } finally { rmSync(root, { recursive: true, force: true }); }
});
