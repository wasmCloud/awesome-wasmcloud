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
    async fn handle(request: Request) -> Result<Response, ErrorCode> {
        let (status, body) = match store::get("api-key".into()).await {
            Ok(secret) => {
                let value = match reveal::reveal(&secret).await {
                    store::SecretValue::String(value) => value.into_bytes(),
                    store::SecretValue::Bytes(value) => value,
                };
                if crate::auth::authorized(&request.get_headers().get("authorization"), &value) {
                    (200, b"authenticated".to_vec())
                } else {
                    (401, b"unauthorized".to_vec())
                }
            }
            Err(store::SecretsError::NotFound) => (404, b"secret not granted".to_vec()),
            Err(_) => (502, b"secret unavailable".to_vec()),
        };
        let headers = Fields::new();
        let _ = headers.append("content-type", b"text/plain; charset=utf-8");
        let _ = headers.append("cache-control", b"no-store");
        if status == 401 {
            let _ = headers.append("www-authenticate", b"Bearer");
        }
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
