# Publishing

Publishing uses two workflow matrices:

- [Components](.github/workflows/publish-components.yml): add a name, project path,
  GHCR image, and optional Cargo feature and expected interface declarations.
- [WIT](.github/workflows/wit.yml): add a name, WIT source directory, and GHCR image.
  Use `ghcr.io/wasmcloud/interfaces/<namespace>/<package>` for wash registry resolution.

Pull requests build and validate the entries without publishing.
Rust builds use stable, test on the native host, and compile for `wasm32-wasip2`.
Library components use their `cdylib` target.
For binary components with multiple executables, select one with Cargo's `default-run` setting.
Projects without a local `wit/` directory skip WIT fetching.
The build helper accepts `FETCH_WIT=true` or `false` for custom component layouts
and `WIT_PROJECT` for a WIT package's dependency-fetching project.
Its artifact license defaults to Apache-2.0 and can be set with `ARTIFACT_LICENSE`.

Merging to `main` publishes WIT at the version in its package declaration
and components at `sha-<full-commit-sha>`.
A component release uses `<name>-v<version>`, matching that component's Cargo version:

```console
git tag -a my-plugin-v0.1.0 -m 'Release my-plugin 0.1.0'
git push origin my-plugin-v0.1.0
```

Each tag releases only its named component; feature variants have their own names.
Publish a new WIT version on `main` before releasing components that need it.
Existing component tags and WIT versions are immutable.
Unchanged WIT keeps its original metadata and provenance.

Every published manifest is attested with GitHub build provenance stored in GHCR.
The workflows verify anonymous pulls and the registry's attestation bundle.
Existing packages must grant this repository's Actions write access.
If a new package is private, make it public and rerun its failed publish job.
Publication runs queue without replacing pending releases; outdated PR runs cancel.

With stable Rust, its `wasm32-wasip2` target, wash, and wasm-tools installed,
the build and registry commands can also run locally:

```console
node .github/scripts/build-artifact.mjs component path/to/project dist/my-plugin.wasm
node .github/scripts/build-artifact.mjs wit path/to/interface dist/interface.wasm
node --test .github/scripts/*.test.mjs
```
