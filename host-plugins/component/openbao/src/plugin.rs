use crate::api::{self, Config, Failure, Owner, Secret};
use std::collections::BTreeMap;

mod bindings {
    wit_bindgen::generate!({ world: "openbao-secret-source", generate_all });
}
use bindings::exports::wasmcloud::host::secret_source::{
    Guest, Request as SourceRequest, SecretValue, SourceError,
};
use bindings::wasi::{
    clocks::monotonic_clock,
    config::store,
    http::{
        client,
        types::{Fields, Method, Request, RequestOptions, Response, Scheme},
    },
};

const MAX_BODY: usize = 1024 * 1024;
struct Component;

fn source_error(error: Failure) -> SourceError {
    match error {
        Failure::NotFound(keys) => SourceError::NotFound(keys),
        Failure::AccessDenied => {
            SourceError::AccessDenied(Some("owner or backend access denied".into()))
        }
        Failure::Unavailable => {
            SourceError::Unavailable(Some("backend request failed or timed out".into()))
        }
        Failure::Invalid(message) => SourceError::Other(Some(message.into())),
    }
}

impl Guest for Component {
    async fn resolve(request: SourceRequest) -> Result<Vec<(String, SecretValue)>, SourceError> {
        resolve(request).await.map_err(source_error)
    }
}

async fn resolve(request: SourceRequest) -> Result<Vec<(String, SecretValue)>, Failure> {
    api::validate_keys(&request.keys)?;
    let values: BTreeMap<_, _> = store::get_all()
        .map_err(|_| Failure::Invalid("could not read plugin configuration"))?
        .into_iter()
        .collect();
    let config = Config::parse(&values)?;
    let owner = request.workload.owner.as_ref().map(|owner| Owner {
        namespace: &owner.namespace,
        kind: &owner.kind,
        name: &owner.name,
        uid: &owner.uid,
    });
    let path = config.document_path(&request.workload.namespace, owner)?;
    if request.keys.is_empty() {
        return Ok(Vec::new());
    }
    let (status, body) = within(
        fetch(&config, &path),
        monotonic_clock::wait_for(u64::from(config.timeout_ms) * 1_000_000),
    )
    .await
    .ok_or(Failure::Unavailable)??;
    Ok(api::decode(status, &body, &request.keys)?
        .into_iter()
        .map(|(key, secret)| {
            (
                key,
                match secret {
                    Secret::String(value) => SecretValue::String(value),
                    Secret::Bytes(value) => SecretValue::Bytes(value),
                },
            )
        })
        .collect())
}

/// One deadline includes headers, all body chunks, and the transport completion
/// future. EOF alone is insufficient evidence of a successful response.
async fn fetch(config: &Config, path: &str) -> Result<(u16, Vec<u8>), Failure> {
    let headers = Fields::new();
    headers
        .append("x-vault-token", config.token.as_bytes())
        .map_err(|_| Failure::Invalid("invalid token header"))?;
    if let Some(namespace) = &config.namespace {
        headers
            .append("x-vault-namespace", namespace.as_bytes())
            .map_err(|_| Failure::Invalid("invalid namespace header"))?;
    }
    headers
        .append("accept", b"application/json")
        .map_err(|_| Failure::Invalid("invalid HTTP headers"))?;
    let (trailers_tx, trailers_rx) = bindings::wit_future::new(|| Ok(None));
    drop(trailers_tx);
    let options = RequestOptions::new();
    let timeout = Some(u64::from(config.timeout_ms) * 1_000_000);
    options
        .set_connect_timeout(timeout)
        .map_err(|_| Failure::Invalid("invalid timeout"))?;
    options
        .set_first_byte_timeout(timeout)
        .map_err(|_| Failure::Invalid("invalid timeout"))?;
    options
        .set_between_bytes_timeout(timeout)
        .map_err(|_| Failure::Invalid("invalid timeout"))?;
    let (request, sent) = Request::new(headers, None, trailers_rx, Some(options));
    request
        .set_method(&Method::Get)
        .map_err(|_| Failure::Invalid("invalid HTTP method"))?;
    let scheme = if config.scheme == "https" {
        Scheme::Https
    } else {
        Scheme::Http
    };
    request
        .set_scheme(Some(&scheme))
        .map_err(|_| Failure::Invalid("invalid HTTP scheme"))?;
    request
        .set_authority(Some(&config.authority))
        .map_err(|_| Failure::Invalid("invalid backend authority"))?;
    request
        .set_path_with_query(Some(path))
        .map_err(|_| Failure::Invalid("invalid document path"))?;
    // wasi:http does not follow redirects. Never send the token to a Location.
    let response = client::send(request)
        .await
        .map_err(|_| Failure::Unavailable)?;
    sent.await.map_err(|_| Failure::Unavailable)?;
    let status = response.get_status_code();
    // Error bodies may contain secrets and are unnecessary for classification.
    if status != 200 {
        return Ok((status, Vec::new()));
    }
    let (consumed_tx, consumed_rx) = bindings::wit_future::new(|| Ok(()));
    let (mut stream, completed) = Response::consume_body(response, consumed_rx);
    let mut body = Vec::new();
    loop {
        let (_, chunk) = stream
            .read(Vec::with_capacity(
                (MAX_BODY - body.len() + 1).min(16 * 1024),
            ))
            .await;
        if chunk.len() > MAX_BODY - body.len() {
            return Err(Failure::Invalid("backend response exceeds the 1 MiB limit"));
        }
        if chunk.is_empty() {
            break;
        }
        body.extend_from_slice(&chunk);
    }
    drop(consumed_tx);
    completed.await.map_err(|_| Failure::Unavailable)?;
    Ok((status, body))
}

async fn within<F: std::future::Future>(
    operation: F,
    timer: impl std::future::Future<Output = ()>,
) -> Option<F::Output> {
    use std::{future::poll_fn, pin::pin, task::Poll};
    let mut operation = pin!(operation);
    let mut timer = pin!(timer);
    poll_fn(|cx| {
        if let Poll::Ready(result) = operation.as_mut().poll(cx) {
            return Poll::Ready(Some(result));
        }
        if timer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

bindings::export!(Component with_types_in bindings);
