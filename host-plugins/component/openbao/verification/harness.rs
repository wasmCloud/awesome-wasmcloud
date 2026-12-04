#![cfg(test)]
use anyhow::Result;
use std::{collections::HashMap, sync::Arc, time::Duration};
use wash_runtime::{
    engine::Engine,
    host::{
        HostApi, HostBuilder,
        allowed_hosts::AllowedHost,
        http::{DynamicRouter, Ingress},
    },
    plugin::{
        HostPlugin, PluginBindingSet, PluginBindings, PluginSecretRef, RequestingWorkload,
        SecretConsumer, SecretRequest, SecretSourceError, SecretValue, WorkloadGrant,
        WorkloadSelector, component_host::ComponentHostPlugin, wasi_config::DynamicConfig,
        wasmcloud_secrets::WasmcloudSecrets,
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
    client.put(format!("{address}/v1/sys/policies/acl/provider"))
        .header("X-Vault-Token", "fixture-root")
        .json(&serde_json::json!({"policy": format!("path \"secret/data/{prefix}/*\" {{ capabilities = [\"read\"] }}")}))
        .send().await?.error_for_status()?;
    let json: serde_json::Value = client
        .post(format!("{address}/v1/auth/token/create"))
        .header("X-Vault-Token", "fixture-root")
        .json(
            &serde_json::json!({"policies": ["provider"], "no_default_policy": true, "ttl": "10m"}),
        )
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
        },
    })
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
                "db-password".into(),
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
            let response = client
                .get(format!("http://{addr}/"))
                .header("Host", name)
                .send()
                .await?;
            assert_eq!(response.status().as_u16(), expected);
            if expected == 200 {
                assert_eq!(response.text().await?, "alpha");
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
        let old = client
            .get(format!("http://{addr}/"))
            .header("Host", "replica-a")
            .send()
            .await?
            .text()
            .await?;
        assert_eq!(old, "alpha");
        assert_eq!(
            host.workload_start(caller("new-replica", Some("owner-a"))?)
                .await?
                .workload_status
                .workload_state,
            WorkloadState::Running
        );
        assert_eq!(
            client
                .get(format!("http://{addr}/"))
                .header("Host", "new-replica")
                .send()
                .await?
                .text()
                .await?,
            "rotated"
        );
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
