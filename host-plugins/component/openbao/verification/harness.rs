#![cfg(test)]
use anyhow::Result;
use std::{collections::HashMap, sync::Arc, time::Duration};
use wash_runtime::{
    config_source::PluginSecretSource,
    engine::Engine,
    host::{
        HostApi, HostBuilder,
        allowed_hosts::AllowedHost,
        http::{DynamicRouter, Ingress},
    },
    plugin::{
        HostPlugin, PluginBindingSet, PluginBindings, PluginSecretFrom, PluginSecretRef,
        RequestingWorkload, SecretConsumer, SecretRequest, SecretSourceError, SecretValue,
        WorkloadGrant, WorkloadSelector, component_host::ComponentHostPlugin,
        wasi_config::DynamicConfig, wasmcloud_secrets::WasmcloudSecrets,
    },
    types::{LocalResources, Workload, WorkloadOwner, WorkloadStartRequest, WorkloadState},
    wit::WitInterface,
};

fn root() -> std::path::PathBuf {
    std::env::var_os("OPENBAO_EXAMPLE_ROOT").unwrap().into()
}

fn engine() -> Result<Engine> {
    // Test backends are published on ephemeral host loopback ports. Their
    // exact origins are still granted independently on each plugin.
    Ok(Engine::builder()
        .with_socket_policy(Arc::new(wash_runtime::sockets::policy::SocketPolicy {
            host_loopback_enabled: true,
            ..Default::default()
        }))
        .build()?)
}

fn request(uid: Option<&str>, keys: &[&str]) -> SecretRequest {
    SecretRequest {
        consumer: SecretConsumer {
            plugin: "wasmcloud-secrets".into(),
            binding: None,
        },
        workload: RequestingWorkload {
            id: "replica-id".into(),
            name: "untrusted-replica-name".into(),
            namespace: "billing".into(),
            owner: uid.map(|uid| WorkloadOwner::new("WorkloadDeployment", "api", uid).unwrap()),
        },
        keys: keys.iter().map(|s| (*s).into()).collect(),
    }
}

async fn source(
    engine: &Engine,
    address: &str,
    token: &str,
    prefix: &str,
    allow_egress: bool,
    host_ref: wash_runtime::host::HostRef,
) -> Result<ComponentHostPlugin> {
    let natives: HashMap<&'static str, Arc<dyn HostPlugin>> = HashMap::from([(
        "wasi-config",
        Arc::new(DynamicConfig::default()) as Arc<dyn HostPlugin>,
    )]);
    let allowed: Arc<[AllowedHost]> = if allow_egress {
        vec![address.parse()?].into()
    } else {
        Arc::from([])
    };
    ComponentHostPlugin::builder()
        .id("openbao")
        .engine(engine.clone())
        .wasm(&std::fs::read(root().join(
            "target/wasm32-wasip2/release/openbao_secret_source.wasm",
        ))?)
        .native_plugins(natives)
        .maybe_host_ref(Some(host_ref))
        .config(HashMap::from([
            ("address".into(), address.into()),
            ("token".into(), token.into()),
            ("prefix".into(), prefix.into()),
            ("allow-http".into(), "true".into()),
            ("timeout-ms".into(), "1000".into()),
        ]))
        .socket_policy(Arc::new(wash_runtime::sockets::policy::SocketPolicy {
            host_loopback_enabled: true,
            ..Default::default()
        }))
        .allowed_hosts(allowed)
        .build()
        .await
}

async fn write(
    client: &reqwest::Client,
    address: &str,
    prefix: &str,
    uid: &str,
    password: &str,
) -> Result<()> {
    client.post(format!("{address}/v1/secret/data/{prefix}/billing/WorkloadDeployment/api/{uid}"))
        .header("X-Vault-Token", "fixture-root")
        .json(&serde_json::json!({"data": {"password": password, "binary": {"base64": "AP8="}, "bad": 42}}))
        .send().await?.error_for_status()?;
    Ok(())
}

async fn token(client: &reqwest::Client, address: &str, prefix: &str) -> Result<String> {
    // One policy per prefix: tests share the backend and run in parallel.
    client.put(format!("{address}/v1/sys/policies/acl/{prefix}"))
        .header("X-Vault-Token", "fixture-root")
        .json(&serde_json::json!({"policy": format!("path \"secret/data/{prefix}/*\" {{ capabilities = [\"read\"] }}")}))
        .send().await?.error_for_status()?;
    let json: serde_json::Value = client
        .post(format!("{address}/v1/auth/token/create"))
        .header("X-Vault-Token", "fixture-root")
        .json(&serde_json::json!({"policies": [prefix], "no_default_policy": true, "ttl": "10m"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(json["auth"]["client_token"].as_str().unwrap().into())
}

fn caller(name: &str, uid: Option<&str>) -> Result<WorkloadStartRequest> {
    let http = WitInterface {
        namespace: "wasi".into(),
        package: "http".into(),
        interfaces: ["incoming-handler".into()].into_iter().collect(),
        version: Some(semver::Version::parse("0.2.2")?),
        name: None,
        config: HashMap::from([("host".into(), name.into())]).into(),
    };
    let secrets = WitInterface {
        namespace: "wasmcloud".into(),
        package: "secrets".into(),
        interfaces: ["store".into(), "reveal".into()].into_iter().collect(),
        version: Some(semver::Version::parse("2.1.0")?),
        name: None,
        config: Default::default(),
    };
    Ok(WorkloadStartRequest {
        workload_id: uuid::Uuid::new_v4().to_string(),
        workload: Workload {
            namespace: "billing".into(),
            name: name.into(),
            owner: uid.map(|uid| WorkloadOwner::new("WorkloadDeployment", "api", uid).unwrap()),
            components: vec![wash_runtime::types::Component {
                name: "caller".into(),
                bytes: bytes::Bytes::from(std::fs::read(
                    root().join("example/target/wasm32-wasip2/release/openbao_example.wasm"),
                )?),
                local_resources: LocalResources {
                    memory_limit_mb: 256,
                    cpu_limit: 1,
                    ..Default::default()
                },
                pool_size: 1,
                max_invocations: 100,
                max_concurrency: 1,
                ..Default::default()
            }],
            host_interfaces: vec![http, secrets],
            annotations: HashMap::new(),
            service: None,
            volumes: vec![],
            plugin_secrets: vec![],
        },
    })
}

/// The caller naming `secrets` on the workload itself (`pluginSecretFrom`),
/// with no `wasmcloud:secrets` host interface: its own WIT imports bind.
fn caller_naming(
    name: &str,
    uid: Option<&str>,
    secrets: Vec<PluginSecretFrom>,
) -> Result<WorkloadStartRequest> {
    let mut request = caller(name, uid)?;
    request
        .workload
        .host_interfaces
        .retain(|interface| interface.package != "secrets");
    request.workload.plugin_secrets = secrets;
    Ok(request)
}

/// A `pluginSecretFrom` reference: `keys` maps the name the workload sees to
/// the catalog entry's key. Empty takes every key under the entry's names.
fn naming(entry: &str, keys: &[(&str, &str)]) -> PluginSecretFrom {
    PluginSecretFrom {
        name: entry.into(),
        keys: keys
            .iter()
            .map(|(as_key, key)| (as_key.to_string(), key.to_string()))
            .collect::<std::collections::BTreeMap<_, _>>(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_openbao_and_vault_compatibility() -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    for backend in ["OPENBAO_ADDR", "VAULT_ADDR"] {
        let address = std::env::var(backend)?;
        let prefix = format!("verify-{}", uuid::Uuid::new_v4());
        write(&client, &address, &prefix, "owner-a", "alpha").await?;
        write(&client, &address, &prefix, "owner-b", "bravo").await?;
        let token = token(&client, &address, &prefix).await?;
        let engine = engine()?;
        let ingress = Ingress::new(DynamicRouter::default(), "127.0.0.1:0".parse()?).await?;
        let addr = ingress.addr();
        let builder = HostBuilder::new()
            .with_engine(engine.clone())
            .with_http_handler(Arc::new(ingress))
            .with_plugin(Arc::new(WasmcloudSecrets::new()))?;
        let host_ref = builder.host_ref();
        let plugin =
            Arc::new(source(&engine, &address, &token, &prefix, true, host_ref.clone()).await?);
        // Feed the actual broker, then import store/reveal from a workload.
        let grant = WorkloadGrant::Only(vec![WorkloadSelector::owner(
            "billing",
            &WorkloadOwner::new("WorkloadDeployment", "api", "owner-a")?,
        )]);
        let bindings = PluginBindings::new().with_plugin(
            PluginBindingSet::new("wasmcloud-secrets").with_base_secrets(HashMap::from([(
                "api-key".into(),
                PluginSecretRef {
                    source: "app-secrets".into(),
                    plugin: "openbao".into(),
                    key: "password".into(),
                    grant,
                },
            )])),
        );
        let host = builder
            .with_plugin(plugin.clone())?
            .with_plugin_bindings(bindings)
            .build()?
            .start()
            .await?;

        let secrets = plugin
            .secret_source()
            .expect("host recognized 0.1.7 source");
        assert_eq!(
            secrets
                .resolve(request(Some("owner-a"), &["password", "binary"]))
                .await?,
            std::collections::BTreeMap::from([
                ("password".into(), SecretValue::new("alpha")),
                ("binary".into(), SecretValue::from_bytes(vec![0, 255])),
            ])
        );
        assert_eq!(
            secrets
                .resolve(request(Some("owner-b"), &["password"]))
                .await?
                .get("password")
                .unwrap()
                .clone(),
            SecretValue::new("bravo")
        );
        assert!(matches!(
            secrets.resolve(request(None, &["password"])).await,
            Err(SecretSourceError::AccessDenied(_))
        ));
        assert!(matches!(
            secrets
                .resolve(request(Some("recreated-owner"), &["password"]))
                .await,
            Err(SecretSourceError::NotFound(_))
        ));
        assert!(
            matches!(secrets.resolve(request(Some("owner-a"), &["password", "missing"])).await, Err(SecretSourceError::NotFound(keys)) if keys == vec!["missing".into()])
        );
        assert!(matches!(
            secrets.resolve(request(Some("owner-a"), &["bad"])).await,
            Err(SecretSourceError::Other(_))
        ));
        for field in ["namespace", "kind", "name"] {
            let mut req = request(Some("owner-a"), &["password"]);
            if field == "namespace" {
                req.workload.namespace = "other".into();
            } else {
                req.workload.owner = Some(WorkloadOwner::new(
                    if field == "kind" {
                        "WorkloadDaemonSet"
                    } else {
                        "WorkloadDeployment"
                    },
                    if field == "name" { "other" } else { "api" },
                    "owner-a",
                )?);
            }
            assert!(matches!(
                secrets.resolve(req).await,
                Err(SecretSourceError::NotFound(_))
            ));
        }
        let denied = source(
            &engine,
            &address,
            "invalid-token",
            &prefix,
            true,
            host_ref.clone(),
        )
        .await?;
        denied.start().await?;
        assert!(matches!(
            denied
                .secret_source()
                .unwrap()
                .resolve(request(Some("owner-a"), &["password"]))
                .await,
            Err(SecretSourceError::AccessDenied(_))
        ));
        denied.stop().await?;
        let denied = source(&engine, &address, &token, &prefix, false, host_ref.clone()).await?;
        denied.start().await?;
        assert!(matches!(
            denied
                .secret_source()
                .unwrap()
                .resolve(request(Some("owner-a"), &["password"]))
                .await,
            Err(SecretSourceError::Unavailable(_))
        ));

        denied.stop().await?;

        for (name, uid, expected) in [
            ("replica-a", Some("owner-a"), 200),
            ("replica-b", Some("owner-a"), 200),
            ("intruder", Some("owner-b"), 404),
            ("unowned", None, 404),
        ] {
            let started = host.workload_start(caller(name, uid)?).await?;
            assert_eq!(
                started.workload_status.workload_state,
                WorkloadState::Running,
                "{}",
                started.workload_status.message
            );
            for (credential, authenticated) in
                [(None, false), (Some("wrong"), false), (Some("alpha"), true)]
            {
                let mut req = client.get(format!("http://{addr}/")).header("Host", name);
                if let Some(credential) = credential {
                    req = req.bearer_auth(credential);
                }
                let response = req.send().await?;
                let status = if expected != 200 {
                    expected
                } else if authenticated {
                    200
                } else {
                    401
                };
                assert_eq!(response.status().as_u16(), status);
                if status == 401 {
                    assert_eq!(response.headers()["www-authenticate"], "Bearer");
                }
                let body = response.text().await?;
                assert!(
                    !body.contains("alpha") && !body.contains("bravo"),
                    "credential leaked in response"
                );
                if status == 200 {
                    assert_eq!(body, "authenticated");
                }
            }
        }
        write(&client, &address, &prefix, "owner-a", "rotated").await?;
        assert_eq!(
            secrets
                .resolve(request(Some("owner-a"), &["password"]))
                .await?
                .get("password")
                .unwrap()
                .clone(),
            SecretValue::new("rotated")
        );
        // Existing bind keeps its snapshot; a new replica gets the rotated value.
        assert_eq!(
            host.workload_start(caller("new-replica", Some("owner-a"))?)
                .await?
                .workload_status
                .workload_state,
            WorkloadState::Running
        );
        for (name, credential, status) in [
            ("replica-a", "alpha", 200),
            ("replica-a", "rotated", 401),
            ("new-replica", "alpha", 401),
            ("new-replica", "rotated", 200),
        ] {
            let response = client
                .get(format!("http://{addr}/"))
                .header("Host", name)
                .bearer_auth(credential)
                .send()
                .await?;
            assert_eq!(response.status().as_u16(), status);
            let body = response.text().await?;
            assert!(
                !body.contains("alpha") && !body.contains("rotated"),
                "credential leaked in response"
            );
            if status == 200 {
                assert_eq!(body, "authenticated");
            }
        }
        client
            .delete(format!(
                "{address}/v1/secret/data/{prefix}/billing/WorkloadDeployment/api/owner-a"
            ))
            .header("X-Vault-Token", "fixture-root")
            .send()
            .await?
            .error_for_status()?;
        assert!(matches!(
            secrets
                .resolve(request(Some("owner-a"), &["password"]))
                .await,
            Err(SecretSourceError::NotFound(_))
        ));
        host.stop().await?;
        println!(
            "{backend}: KV v2, binary, owner namespace/kind/name/UID isolation, missing/denied/deleted, broker grants and bind-time rotation passed"
        );
    }
    Ok(())
}

/// Exercise failure paths using raw HTTP peers, including a valid JSON body
/// whose declared transport length is incomplete. None may produce a value.
/// wasmCloud 2.14 workload references: the host catalog grants `app-secrets`
/// to one owner, and each workload names the entry and picks what to call its
/// keys. Nothing is declared on `wasmcloud-secrets`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workload_references_select_and_rename_catalog_keys() -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    for backend in ["OPENBAO_ADDR", "VAULT_ADDR"] {
        let address = std::env::var(backend)?;
        let prefix = format!("verify-{}", uuid::Uuid::new_v4());
        write(&client, &address, &prefix, "owner-a", "alpha").await?;
        write(&client, &address, &prefix, "owner-b", "bravo").await?;
        let token = token(&client, &address, &prefix).await?;
        let engine = engine()?;
        let ingress = Ingress::new(DynamicRouter::default(), "127.0.0.1:0".parse()?).await?;
        let addr = ingress.addr();
        let builder = HostBuilder::new()
            .with_engine(engine.clone())
            .with_http_handler(Arc::new(ingress))
            .with_plugin(Arc::new(WasmcloudSecrets::new()))?;
        let host_ref = builder.host_ref();
        let plugin = Arc::new(source(&engine, &address, &token, &prefix, true, host_ref).await?);
        // The entry calls the backend's `password` field `db-password`.
        let entry = PluginSecretSource::new(
            "openbao",
            [("db-password".to_string(), "password".into())],
            WorkloadGrant::Only(vec![WorkloadSelector::owner(
                "billing",
                &WorkloadOwner::new("WorkloadDeployment", "api", "owner-a")?,
            )]),
        );
        let host = builder
            .with_plugin(plugin)?
            .with_plugin_bindings(
                PluginBindings::new()
                    .with_plugin(PluginBindingSet::new("wasmcloud-secrets"))
                    .with_secret_catalog([("app-secrets".into(), entry)]),
            )
            .build()?
            .start()
            .await?;

        // Renamed to the key the caller reads: authenticates with the value.
        // Taken whole: the caller sees `db-password`, so `api-key` is absent.
        for (name, reference, credential, status) in [
            (
                "renamed",
                naming("app-secrets", &[("api-key", "db-password")]),
                "alpha",
                200,
            ),
            ("whole-entry", naming("app-secrets", &[]), "alpha", 404),
        ] {
            let started = host
                .workload_start(caller_naming(name, Some("owner-a"), vec![reference])?)
                .await?;
            assert_eq!(
                started.workload_status.workload_state,
                WorkloadState::Running,
                "{name}: {}",
                started.workload_status.message
            );
            let response = client
                .get(format!("http://{addr}/"))
                .header("Host", name)
                .bearer_auth(credential)
                .send()
                .await?;
            assert_eq!(response.status().as_u16(), status, "{name}");
            let body = response.text().await?;
            assert!(!body.contains("alpha"), "credential leaked in response");
        }

        // A different owner, or an entry the host does not serve, fails the
        // start instead of running without the secret.
        for (name, uid, entry) in [
            ("intruder", "owner-b", "app-secrets"),
            ("unknown", "owner-a", "no-such-entry"),
        ] {
            let started = host
                .workload_start(caller_naming(
                    name,
                    Some(uid),
                    vec![naming(entry, &[("api-key", "db-password")])],
                )?)
                .await;
            let refused = match started {
                Ok(resp) => resp.workload_status.workload_state != WorkloadState::Running,
                Err(_) => true,
            };
            assert!(refused, "{name} started with a secret it may not have");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_completion_limits_and_deadlines() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for case in [
        "truncated",
        "oversized",
        "invalid-json",
        "redirect",
        "stalled",
        "trickling",
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = format!("http://{}", listener.local_addr()?);
        let fixture_address = address.clone();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                let byte = socket.read_u8().await?;
                request.push(byte);
                anyhow::ensure!(request.len() < 16384, "unexpected request size");
            }
            match case {
                "truncated" => {
                    let body = r#"{"data":{"data":{"password":"must-not-escape"}}}"#;
                    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()+10).as_bytes()).await?;
                }
                "oversized" => {
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1048577\r\n\r\n")
                        .await?;
                    // It is fine for the source to close as soon as it hits its limit.
                    let _ = socket.write_all(&vec![b'x'; 1048577]).await;
                }
                "invalid-json" => {
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nsecret!!")
                        .await?
                }
                "redirect" => {
                    socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: {address}/elsewhere\r\nContent-Length: 0\r\n\r\n").as_bytes()).await?;
                    // Following the redirect would deliver a second request with
                    // a credential; explicitly prove that it never arrives.
                    anyhow::ensure!(
                        tokio::time::timeout(Duration::from_millis(200), listener.accept())
                            .await
                            .is_err(),
                        "redirect followed"
                    );
                }
                "stalled" => tokio::time::sleep(Duration::from_secs(3)).await,
                "trickling" => {
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n")
                        .await?;
                    for _ in 0..20 {
                        if socket.write_all(b" ").await.is_err() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
                _ => unreachable!(),
            }
            Ok::<_, anyhow::Error>(())
        });
        let engine = engine()?;
        let ingress = Ingress::new(DynamicRouter::default(), "127.0.0.1:0".parse()?).await?;
        let builder = HostBuilder::new()
            .with_engine(engine.clone())
            .with_http_handler(Arc::new(ingress));
        let plugin = Arc::new(
            source(
                &engine,
                &fixture_address,
                "fixture-token",
                "wasmcloud",
                true,
                builder.host_ref(),
            )
            .await?,
        );
        let host = builder
            .with_plugin(plugin.clone())?
            .build()?
            .start()
            .await?;
        let started = std::time::Instant::now();
        let result = plugin
            .secret_source()
            .unwrap()
            .resolve(request(Some("owner-a"), &["password"]))
            .await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{case}: deadline was not enforced"
        );
        match case {
            "oversized" | "invalid-json" | "redirect" => assert!(
                matches!(result, Err(SecretSourceError::Other(_))),
                "{case}: {result:?}"
            ),
            _ => assert!(
                matches!(result, Err(SecretSourceError::Unavailable(_))),
                "{case}: {result:?}"
            ),
        }
        host.stop().await?;
        if case == "redirect" {
            server.await??;
        } else {
            server.abort();
        }
    }
    Ok(())
}

/// TLS must authenticate the peer before the source sends its backend token.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn https_validates_certificates_before_sending_credentials() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::{
        TlsAcceptor,
        rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer},
    };
    use wash_runtime::host::http::DefaultOutgoingHandler;

    wash_runtime::init_crypto();
    for case in ["trusted", "untrusted", "wrong-hostname", "expired"] {
        let mut params = rcgen::CertificateParams::new(vec![
            if case == "wrong-hostname" {
                "other.example"
            } else {
                "127.0.0.1"
            }
            .into(),
        ])?;
        if case == "expired" {
            params.not_before = rcgen::date_time_ymd(2000, 1, 1);
            params.not_after = rcgen::date_time_ymd(2001, 1, 1);
        }
        let key = rcgen::KeyPair::generate()?;
        let cert = params.self_signed(&key)?;
        let config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )?;
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let mut roots = RootCertStore::empty();
        if case == "untrusted" {
            roots.add(
                rcgen::generate_simple_self_signed(vec!["unrelated.example".into()])?
                    .cert
                    .der()
                    .clone(),
            )?;
        } else {
            roots.add(cert.der().clone())?;
        }
        let tls = Arc::new(
            ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = format!("https://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let Ok(mut stream) = acceptor.accept(socket).await else {
                return Ok::<_, anyhow::Error>(false);
            };
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await?);
                anyhow::ensure!(request.len() < 16384, "unexpected request size");
            }
            let request = String::from_utf8(request)?;
            anyhow::ensure!(
                request
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("x-vault-token: fixture-token")),
                "expected backend token"
            );
            let body = r#"{"data":{"data":{"password":"tls-secret"}}}"#;
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await?;
            stream.shutdown().await?;
            Ok(true)
        });
        let engine = engine()?;
        let ingress = Ingress::builder(DynamicRouter::default(), "127.0.0.1:0".parse()?)
            .outgoing_handler(DefaultOutgoingHandler::with_tls_config(tls))
            .build()
            .await?;
        let builder = HostBuilder::new()
            .with_engine(engine.clone())
            .with_http_handler(Arc::new(ingress));
        let plugin = Arc::new(
            source(
                &engine,
                &address,
                "fixture-token",
                "wasmcloud",
                true,
                builder.host_ref(),
            )
            .await?,
        );
        let host = builder
            .with_plugin(plugin.clone())?
            .build()?
            .start()
            .await?;
        let result = plugin
            .secret_source()
            .unwrap()
            .resolve(request(Some("owner-a"), &["password"]))
            .await;
        if case == "trusted" {
            assert_eq!(
                result?.get("password"),
                Some(&SecretValue::new("tls-secret"))
            );
        } else {
            assert!(
                matches!(result, Err(SecretSourceError::Unavailable(_))),
                "{case}: {result:?}"
            );
        }
        let received_token = tokio::time::timeout(Duration::from_secs(3), server).await???;
        assert_eq!(
            received_token,
            case == "trusted",
            "{case}: credentials reached an unauthenticated peer"
        );
        host.stop().await?;
    }
    Ok(())
}
