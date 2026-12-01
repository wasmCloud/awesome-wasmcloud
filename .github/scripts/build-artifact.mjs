import { execFile } from 'node:child_process';
import { copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, realpathSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

export const run = promisify(execFile);

export async function fetchComponentWit(item, cwd, execute = run) {
  if (item.fetchWit ?? existsSync(join(cwd, 'wit'))) await execute('wash', ['wit', 'fetch'], { cwd, timeout: 180_000 });
}

export async function testComponent(cwd, target, features, execute = run) {
  const { stdout } = await execute('rustc', ['-vV'], { cwd, timeout: 30_000 });
  const host = /^host: (\S+)$/m.exec(stdout)?.[1];
  if (!host) throw new Error('rustc did not report its native host target');
  return execute('cargo', ['test', '--locked', '--target', host, '--target-dir', target, ...features], { cwd, timeout: 600_000, maxBuffer: 8 << 20 });
}

export function componentTarget(pkg) {
  const library = pkg?.targets.find(t => t.crate_types.includes('cdylib'));
  if (library) return { name: library.name, args: ['--lib'] };
  const binaries = pkg?.targets.filter(t => t.kind.includes('bin')) ?? [];
  const binary = pkg?.default_run ? binaries.find(t => t.name === pkg.default_run)
    : binaries.length === 1 ? binaries[0] : undefined;
  if (!binary) throw new Error(binaries.length > 1
    ? 'Multiple executables: set default-run in Cargo.toml to select the component'
    : 'Project has no component library or selected executable');
  return { name: binary.name, args: ['--bin', binary.name] };
}

async function main([kind, directory, output, feature, ...extra]) {
  if (!['wit', 'component'].includes(kind) || !directory || !output || extra.length ||
      (feature && !/^[a-zA-Z0-9_-]+$/.test(feature))) throw new Error('Usage: build-artifact.mjs <wit|component> <directory> <output.wasm> [feature]');
  const cwd = realpathSync(directory);
  const staged = mkdtempSync(join(tmpdir(), 'artifact-build-'));
  const raw = join(staged, 'raw.wasm');
  const source = 'https://github.com/wasmCloud/awesome-wasmcloud';
  const revision = process.env.GITHUB_SHA ?? (await run('git', ['rev-parse', 'HEAD'])).stdout.trim();
  let version;
  try {
    if (kind === 'wit') {
      if (process.env.WIT_PROJECT) await run('wash', ['wit', 'fetch'], { cwd: resolve(process.env.WIT_PROJECT), timeout: 180_000 });
      cpSync(cwd, join(staged, 'wit'), { recursive: true });
      await run('wash', ['wit', 'build', '--output-file', raw], { cwd: staged });
      const { stdout } = await run('wasm-tools', ['component', 'wit', raw], { maxBuffer: 8 << 20 });
      version = /^package [^@\s]+@([^;\s]+);/m.exec(stdout)?.[1];
    } else {
      const fetchWit = process.env.FETCH_WIT;
      if (fetchWit && !['true', 'false'].includes(fetchWit)) throw new Error('FETCH_WIT must be true or false');
      await fetchComponentWit({ fetchWit: fetchWit ? fetchWit === 'true' : undefined }, cwd);
      const { stdout } = await run('cargo', ['metadata', '--locked', '--no-deps', '--format-version', '1'], { cwd, maxBuffer: 8 << 20 });
      const pkg = JSON.parse(stdout).packages?.find(p => resolve(p.manifest_path) === join(cwd, 'Cargo.toml'));
      const target = componentTarget(pkg);
      version = pkg.version;
      const targetDir = join(cwd, 'target', `publish-${feature || 'default'}`);
      const features = feature ? ['--features', feature] : [];
      await testComponent(cwd, targetDir, features);
      await run('cargo', ['build', '--locked', '--target', 'wasm32-wasip2', '--release', '--target-dir', targetDir,
        ...target.args, ...features], { cwd, timeout: 600_000, maxBuffer: 8 << 20 });
      copyFileSync(join(targetDir, 'wasm32-wasip2', 'release', `${target.name}.wasm`), raw);
    }
    if (!version) throw new Error('Artifact has no package version');
    mkdirSync(dirname(resolve(output)), { recursive: true });
    await run('wasm-tools', ['metadata', 'add', raw, '--output', output, '--source', source, '--revision', revision,
      '--version', version, '--licenses', process.env.ARTIFACT_LICENSE || 'Apache-2.0', '--authors', 'wasmCloud Maintainers']);
    await run('wasm-tools', ['validate', '--features', 'all', output]);
    const { stdout: wit } = await run('wasm-tools', ['component', 'wit', output], { maxBuffer: 8 << 20 });
    const declarations = new Set(wit.split(/\r?\n/).map(line => line.trim()));
    for (const declaration of (process.env.EXPECT ?? '').split('\n').map(s => s.trim()).filter(Boolean)) {
      if (!declarations.has(declaration)) throw new Error(`Missing interface: ${declaration}`);
    }
    const locks = await run('git', ['status', '--porcelain', '--untracked-files=all', '--', '**/Cargo.lock', '**/wkg.lock']);
    if (locks.stdout.trim()) throw new Error(`Commit dependency lock changes before publishing:\n${locks.stdout}`);
    console.log(`Built ${output} (${version})`);
  } finally { rmSync(staged, { recursive: true, force: true }); }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try { await main(process.argv.slice(2)); }
  catch (error) { console.error(error.message); if (error.stderr || error.stdout) console.error(error.stderr || error.stdout); process.exitCode = 1; }
}
