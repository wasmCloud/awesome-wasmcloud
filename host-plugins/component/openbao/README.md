# OpenBao secret source

A Rust host component plugin that reads OpenBao or HashiCorp Vault KV v2
secrets for the wasmCloud host's secrets broker. It exports
`wasmcloud:host/secret-source@0.1.7`, whose request includes the workload's
verified owner. Workloads read the resulting bind-time values through the
native `wasmcloud-secrets` plugin; this source exports no workload-facing
secrets interfaces.

```text
OpenBao / Vault KV v2 ← wasi:http ← openbao host component
                                      ↑ resolve(owner, keys)
                                 host secrets broker
                                      ↓ bind-time values
                                 wasmcloud-secrets
                                      ↑ store.get / reveal
                                  caller workload
```

This follows the host-source pattern in the
[cosmos-data secrets component](https://github.com/cosmonic-enterprise/cosmos-data/tree/main/host-component/secrets-component),
with a new KV v2 implementation and owner-based scoping. It requires a runtime
with `host-component-plugins` and `wasi-config` enabled and the owner-aware
host contract. Tested against wasmCloud
[v2.14.0](https://github.com/wasmCloud/wasmCloud/releases/tag/v2.14.0)
(`d1ffd08c4dca28b39b6146bbde123b3ac8c395ed`), using wash 2.14.0 to build and
wit-bindgen 0.63.0. Older runtimes using host WIT 0.1.6 lack the owner field
and cannot load this source. [Workload references](#choose-how-workloads-get-secrets)
need wasmCloud 2.14 or later; entry-level grants work from 2.13.

## Build

Install Rust with `wasm32-wasip2`, wash, and (for verification) Node.js 22+,
Docker, and a wasmCloud source checkout at the release above.

```sh
wash build
cd example
wash build
```

The plugin artifact is
`target/wasm32-wasip2/release/openbao_secret_source.wasm`; the caller is
`example/target/wasm32-wasip2/release/openbao_example.wasm`. Host WIT is
[vendored with provenance](wit-deps/README.md); wash fetches the WASI packages
and the caller's secrets WIT using the committed lockfiles.

## Owner-scoped storage

Each owner gets one KV v2 document:

```text
<mount>/<prefix>/<owner.namespace>/<owner.kind>/<owner.name>/<owner.uid>
secret/wasmcloud/billing/WorkloadDeployment/api/<controller-uid>
```

The HTTP read is `GET /v1/<mount>/data/<prefix>/.../<uid>`. The catalog's
backend keys select fields in that document, rather than paths. For example,
`api-key: password` delivers its `password` field to the native broker as
`api-key`. One resolve reads one document and returns every requested
field or an error; extra document fields are never returned. Strings remain
strings. Binary material uses a field value such as `{"base64":"AP8="}` and
becomes the WIT `bytes` variant. Other JSON types are rejected.

Seed a document using the actual controller UID from your cluster:

```sh
export BAO_ADDR=https://bao.example:8200
owner_uid=$(kubectl -n billing get workloaddeployment api -o jsonpath='{.metadata.uid}')
bao kv put -mount=secret "wasmcloud/billing/WorkloadDeployment/api/$owner_uid" \
  password=example-only
```

Vault uses the same document layout and `vault kv put -mount=secret ...`.
The mount must use KV v2. These are the documented
[OpenBao](https://openbao.org/api-docs/secret/kv/kv-v2/) and
[Vault](https://developer.hashicorp.com/vault/api-docs/secret/kv/kv-v2)
KV v2 read envelopes and endpoints.

Every owner field participates in the path, including kind and UID, so a
recreated controller must be provisioned with a new document. Missing owners
are refused; there is no fallback to the replica name, annotations, or
`workload.name`. Path components accept ASCII letters, numbers, `-`, `_`,
and `.`, excluding empty, `.` and `..` components. The owner namespace must
equal the workload namespace. Under the operator, owner identity is verified
by the control plane. A standalone host trusts the sender of start requests;
only trusted senders should be allowed to supply those identities.

## Wire the host broker

[example/host.yaml](example/host.yaml) is a host configuration fragment to
merge with your host's transport settings. Paths are relative to the project
directory; run the host from this plugin directory. Mount a file named `token`
under `/etc/wasmcloud/openbao/` containing a backend token with read access to
the intended documents. For example, its OpenBao/Vault policy can grant:

```hcl
path "secret/data/wasmcloud/billing/WorkloadDeployment/api/*" {
  capabilities = ["read"]
}
```

The file is read through a static `secrets:` source at plugin load; the token
is delivered only to this source's `wasi:config` view. Workloads never receive
it. `allowedHosts` must allow the backend origin on the source plugin itself.
Configure HTTPS and a certificate trusted by the host for remote backends.
For a private CA, start `wash host` with
`--http-client-ca-path /etc/wasmcloud/ca/bao.pem`; this configures trust for
outbound component HTTP. Certificate-chain, validity, and hostname checks stay
enabled. The source sends its backend token only after the verified handshake.

The host fragment grants `app-secrets` to the `billing` namespace's
`WorkloadDeployment/api` owner. Add `uid` to pin the grant to one controller
instance. Unlike a grant by workload name alone, `kind` matches the verified
owner. Workloads outside an entry-level native secrets grant receive no such
keys. A granted workload whose document or requested field is missing fails
its bind.

The [caller world](example/wit/world.wit) imports `store` and `reveal` from
`wasmcloud:secrets@2.1.0` and exports a WASI HTTP handler. With an
entry-level grant, declare HTTP ingress and those secrets interfaces on the
workload, with no inline secret config. With a
[workload reference](#choose-how-workloads-get-secrets), declare only HTTP
ingress and name the entry with `pluginSecretFrom`.
The [caller implementation](example/src/component.rs) reads `api-key` and uses
it to authenticate an `Authorization: Bearer <api-key>` request. It returns
`authenticated` on success and HTTP 401 for missing or incorrect credentials,
without putting the key in a response. The comparison uses `subtle` to compare
equal-length secret bytes in constant time; empty keys and duplicate headers
are rejected. Use HTTPS ingress when exposing this endpoint. The verification
command below deploys this caller twice under one owner, checks withheld
grants, and proves rotation by which key each replica accepts.

## Choose how workloads get secrets

The source plugin is the same either way. What changes is who decides which
keys a workload receives, and under what names.

**Entry-level grant.** [example/host.yaml](example/host.yaml) lists the
catalog entry on the native `wasmcloud-secrets` plugin
(`secretFrom: [app-secrets]`). Every workload the entry's `workloads` grant
admits receives every key of the entry, under the entry's names. The
workload declares the `wasmcloud:secrets` interfaces under `hostInterfaces`
and names no secrets itself.

**Workload references** (wasmCloud 2.14+).
[example/host-references.yaml](example/host-references.yaml) publishes the
same entry and grant but does not list it on `wasmcloud-secrets`. Each
Workload names the entry with `pluginSecretFrom` and selects keys, optionally
renaming them, as in
[example/workload-deployment.yaml](example/workload-deployment.yaml):

```yaml
pluginSecretFrom:
  - name: app-secrets
    keys:
      - key: db-password   # the entry's key
        as: api-key        # what the caller's store.get asks for
```

The host checks the grant, then asks this source for the values. The
operator passes only the entry's name; values never pass through it or a
Kubernetes Secret. The workload needs no `wasmcloud:secrets` entry under
`hostInterfaces`, because its component's own `store`/`reveal` imports bind.

| | Entry-level grant | Workload references |
| --- | --- | --- |
| Runtime | wasmCloud 2.13+ | wasmCloud 2.14+ host and operator |
| Who picks the keys | Platform, in host config | Platform grants; each workload selects |
| What a granted workload gets | Every key of the entry | Only the keys it names |
| Key names | Fixed by the entry; code must match | Renamed per workload with `as` |
| Workload spec | `wasmcloud:secrets` in `hostInterfaces` | `pluginSecretFrom`, no `hostInterfaces` entry |
| Workload outside the grant | Starts; `store.get` returns not-found | Fails to start |
| Unknown entry or key | Host config error | Workload fails to start |

Pros of entry-level grants:

- Works on 2.13 hosts, so it fits mixed or older fleets.
- Workload manifests carry no secret wiring at all, so a platform team keeps
  every secret decision in host config.
- A grant that admits many workloads hands them all the same names, which is
  simple when they share one convention.

Cons of entry-level grants:

- No per-workload least privilege: a workload that needs one key still
  receives every key the entry lists.
- Code must use the entry's key names. A workload expecting `api-key` cannot
  read an entry that calls it `db-password` without a code or config change.
- Giving one application a new key means changing host config that every
  granted workload sees.
- A workload outside the grant still starts, and only notices at the first
  `store.get`.

Pros of workload references:

- Least privilege: each workload receives only the keys it names.
- Renaming with `as` maps a shared entry onto the names existing code
  already reads, with no code change.
- The application's manifest records exactly which secrets it uses, so the
  choice is reviewable next to the code, while the platform still owns the
  grant.
- Misconfiguration fails at start: an unknown entry or key, or a workload
  outside the grant, fails to start instead of running without its secret.
- The operator places such workloads only on hosts that advertise
  `plugin-secret-refs`.

Cons of workload references:

- Every host and the operator must run 2.14 or later.
- An unknown entry, an ungranted entry, and an entry reserved for a host
  plugin (one another plugin such as `wasmcloud-postgres` binds) return the
  same error on purpose, so the message does not say which one it was.
- Every host the workload can land on must serve the entry. When host groups
  carry different catalogs, add a `hostSelector`.
- Each workload spec has one more block to keep in sync with the catalog.

In both modes the `workloads` grant is the security boundary, and a workload
that imports `reveal` can read the value. Prefer workload references on 2.14
fleets; keep entry-level grants for 2.13 hosts or for a single secret set
that every granted workload should receive unchanged.

## Configuration

All keys come from the plugin's own `config` / `configFrom` / `secretFrom`.

| Key | Default | Meaning |
| --- | --- | --- |
| `address` | required | HTTP(S) origin, with optional port; no credentials, path, query or fragment |
| `token` | required | Backend token; use a static `secretFrom` source |
| `mount` | `secret` | KV v2 mount path |
| `prefix` | `wasmcloud` | Root below the mount |
| `namespace` | unset | Optional backend namespace, sent as `X-Vault-Namespace`; separate from workload namespace |
| `timeout-ms` | `5000` | Entire HTTP operation, from 1 to 30000 ms |
| `allow-http` | unset | Must be exactly `true` to use HTTP for local development |

Requests use `X-Vault-Token`. Redirects are refused. Success bodies are bounded
to 1 MiB and checked against the transport completion future before decoding.
Errors never include backend bodies, tokens, or values. HTTP 401/403 maps to
`access-denied`, 404 or absent fields to `not-found`, and 429/5xx or transport
failure to `unavailable`. Invalid documents and other HTTP statuses map to
`other`.

No cache is kept: each bind fetches the latest version. Existing bindings keep
their snapshot until rebound; token/config changes require plugin reload.
This example supports token authentication and KV v2 reads. It does not
implement token renewal, AppRole/Kubernetes login, dynamic leases, KV v1, or
client certificates. Backend namespace header forwarding is available but
Vault Enterprise namespace behavior is outside the compatibility suite.

## Verification

From this directory:

```sh
cargo test --locked
cargo test --locked --manifest-path example/Cargo.toml
node verification/run.mjs --runtime-source /path/to/wasmCloud
```

The runner builds both components, starts temporary OpenBao 2.4.1 and Vault
1.21.1 dev servers from digest-pinned images, creates read-only provider
tokens, and exercises real component stores and the native broker. Containers
and temporary harness files are cleaned up even when tests fail. Use
`--skip-build` for already-built components, `--target-dir /path/to/cache` to
reuse a Cargo cache, and `--offline` when dependencies are already available.

Coverage includes text and binary values, atomic missing-field errors,
owner namespace/kind/name/UID isolation, missing owners, ACL rejection,
egress denial, soft-deleted documents, two replicas sharing one owner,
withheld grants, and rotation reaching only a new bind. Workload references
are checked separately: a renamed key authenticates the caller, taking the
whole entry leaves the renamed key absent, and both a workload outside the
grant and an unknown entry fail to start. These checks establish
KV v2 compatibility for the tested releases. Raw HTTP peers also check
truncated bodies, the size limit, invalid JSON, redirect refusal, and deadlines
for both stalled and trickling responses. The suite does not certify general
Vault compliance. Separate HTTPS fixtures verify trusted certificates and
reject untrusted, expired, and hostname-mismatched certificates before the
backend token reaches the peer. Cleanup errors fail verification.
