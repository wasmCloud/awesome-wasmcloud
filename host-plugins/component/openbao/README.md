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
[`b1d5462407a197c581d6c9ec017be26a9b613c6e`](https://github.com/wasmCloud/wasmCloud/commit/b1d5462407a197c581d6c9ec017be26a9b613c6e),
using wash 2.7.0 to build and wit-bindgen 0.63.0. Older runtimes using host WIT
0.1.6 lack the owner field and cannot load this source.

## Build

Install Rust with `wasm32-wasip2`, wash, and (for verification) Node.js 22+,
Docker, and a wasmCloud source checkout at the revision above.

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
`wasmcloud:secrets@2.1.0` and exports a WASI HTTP handler. Declare HTTP ingress
and those secrets interfaces on the workload, with no inline secret config.
The [caller implementation](example/src/component.rs) reads `api-key` and uses
it to authenticate an `Authorization: Bearer <api-key>` request. It returns
`authenticated` on success and HTTP 401 for missing or incorrect credentials,
without putting the key in a response. The comparison uses `subtle` to compare
equal-length secret bytes in constant time; empty keys and duplicate headers
are rejected. Use HTTPS ingress when exposing this endpoint. The verification
command below deploys this caller twice under one owner, checks withheld
grants, and proves rotation by which key each replica accepts.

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
withheld grants, and rotation reaching only a new bind. These checks establish
KV v2 compatibility for the tested releases. Raw HTTP peers also check
truncated bodies, the size limit, invalid JSON, redirect refusal, and deadlines
for both stalled and trickling responses. The suite does not certify general
Vault compliance. Separate HTTPS fixtures verify trusted certificates and
reject untrusted, expired, and hostname-mismatched certificates before the
backend token reaches the peer. Cleanup errors fail verification.
