//! Local demonstration: reveal the test credential delivered by the broker.
//! Applications would use this value for their backend request instead.
mod bindings {
    wit_bindgen::generate!({ world: "example", generate_all });
}
use bindings::{
    exports::wasi::http::handler::Guest,
    wasi::http::types::{ErrorCode, Fields, Request, Response},
    wasmcloud::secrets::{reveal, store},
};
struct Component;
impl Guest for Component {
    async fn handle(_: Request) -> Result<Response, ErrorCode> {
        let (status, body) = match store::get("db-password".into()).await {
            Ok(secret) => match reveal::reveal(&secret).await {
                store::SecretValue::String(value) => (200, value.into_bytes()),
                store::SecretValue::Bytes(value) => (200, value),
            },
            Err(store::SecretsError::NotFound) => (404, b"secret not granted".to_vec()),
            Err(_) => (502, b"secret unavailable".to_vec()),
        };
        let headers = Fields::new();
        let _ = headers.append("content-type", b"application/octet-stream");
        let _ = headers.append("cache-control", b"no-store");
        let (mut writer, reader) = bindings::wit_stream::new();
        let (trailers_tx, trailers_rx) = bindings::wit_future::new(|| Ok(None));
        wit_bindgen::spawn_local(async move {
            writer.write_all(body).await;
            drop(writer);
            let _ = trailers_tx.write(Ok(None)).await;
        });
        let (response, _) = Response::new(headers, Some(reader), trailers_rx);
        let _ = response.set_status_code(status);
        Ok(response)
    }
}
bindings::export!(Component with_types_in bindings);
