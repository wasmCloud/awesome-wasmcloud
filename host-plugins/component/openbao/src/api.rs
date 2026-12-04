use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    NotFound(Vec<String>),
    AccessDenied,
    Unavailable,
    Invalid(&'static str),
}

#[derive(PartialEq, Eq)]
pub enum Secret {
    String(String),
    Bytes(Vec<u8>),
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::String(_) => "String([redacted])",
            Self::Bytes(_) => "Bytes([redacted])",
        })
    }
}

// Deliberately no Debug: config contains the backend token.
pub struct Config {
    pub scheme: String,
    pub authority: String,
    pub mount: String,
    pub prefix: String,
    pub token: String,
    pub namespace: Option<String>,
    pub timeout_ms: u32,
}

impl Config {
    pub fn parse(values: &BTreeMap<String, String>) -> Result<Self, Failure> {
        let invalid = Failure::Invalid("invalid OpenBao configuration");
        let address = values.get("address").ok_or(invalid)?;
        let url = url::Url::parse(address)
            .map_err(|_| Failure::Invalid("address must be an absolute HTTP(S) origin"))?;
        if !matches!(url.scheme(), "https" | "http")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Failure::Invalid(
                "address must be an HTTP(S) origin without credentials, path, query or fragment",
            ));
        }
        if url.scheme() == "http" && values.get("allow-http").map(String::as_str) != Some("true") {
            return Err(Failure::Invalid(
                "HTTP requires allow-http=true; use HTTPS outside local development",
            ));
        }
        let token = values
            .get("token")
            .filter(|s| !s.is_empty() && header_value(s))
            .ok_or(Failure::Invalid(
                "token is required and must be a valid header value",
            ))?
            .clone();
        let namespace = values.get("namespace").cloned();
        if namespace
            .as_ref()
            .is_some_and(|s| s.is_empty() || !header_value(s))
        {
            return Err(Failure::Invalid("invalid backend namespace"));
        }
        let mount = values.get("mount").map(String::as_str).unwrap_or("secret");
        let prefix = values
            .get("prefix")
            .map(String::as_str)
            .unwrap_or("wasmcloud");
        if !path(mount) || !path(prefix) {
            return Err(Failure::Invalid(
                "mount and prefix must contain safe, nonempty path segments",
            ));
        }
        let timeout_ms = values
            .get("timeout-ms")
            .map(|s| s.parse::<u32>())
            .transpose()
            .map_err(|_| Failure::Invalid("timeout-ms must be an integer from 1 to 30000"))?
            .unwrap_or(5000);
        if !(1..=30000).contains(&timeout_ms) {
            return Err(Failure::Invalid(
                "timeout-ms must be an integer from 1 to 30000",
            ));
        }
        Ok(Self {
            scheme: url.scheme().into(),
            authority: url[url::Position::BeforeHost..url::Position::AfterPort].into(),
            mount: mount.into(),
            prefix: prefix.into(),
            token,
            namespace,
            timeout_ms,
        })
    }

    pub fn document_path(
        &self,
        workload_namespace: &str,
        owner: Option<Owner<'_>>,
    ) -> Result<String, Failure> {
        let owner = owner.ok_or(Failure::AccessDenied)?;
        if owner.namespace != workload_namespace
            || ![owner.namespace, owner.kind, owner.name, owner.uid]
                .into_iter()
                .all(segment)
        {
            return Err(Failure::AccessDenied);
        }
        Ok(format!(
            "/v1/{}/data/{}/{}/{}/{}/{}",
            self.mount, self.prefix, owner.namespace, owner.kind, owner.name, owner.uid
        ))
    }
}

pub struct Owner<'a> {
    pub namespace: &'a str,
    pub kind: &'a str,
    pub name: &'a str,
    pub uid: &'a str,
}

fn header_value(value: &str) -> bool {
    value.bytes().all(|b| (0x20..=0x7e).contains(&b))
}

fn segment(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && value.len() <= 253
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn path(value: &str) -> bool {
    value.split('/').all(segment)
}

pub fn validate_keys(keys: &[String]) -> Result<(), Failure> {
    let mut unique = BTreeSet::new();
    if keys.len() > 128 || keys.iter().any(|k| !segment(k) || !unique.insert(k)) {
        return Err(Failure::Invalid(
            "request must contain at most 128 unique field names with safe characters",
        ));
    }
    Ok(())
}

/// Decode only requested fields. Never reflect backend bodies or parse errors
/// into diagnostics: either can contain secret values.
pub fn decode(status: u16, body: &[u8], keys: &[String]) -> Result<Vec<(String, Secret)>, Failure> {
    match status {
        200 => {}
        403 | 401 => return Err(Failure::AccessDenied),
        404 => return Err(Failure::NotFound(keys.to_vec())),
        429 | 500..=599 => return Err(Failure::Unavailable),
        _ => return Err(Failure::Invalid("unexpected backend HTTP status")),
    }
    let json: Value = serde_json::from_slice(body)
        .map_err(|_| Failure::Invalid("backend returned invalid JSON"))?;
    let data = json
        .pointer("/data/data")
        .and_then(Value::as_object)
        .ok_or(Failure::Invalid("backend response is not a KV v2 document"))?;
    let missing: Vec<_> = keys
        .iter()
        .filter(|k| !data.contains_key(*k))
        .cloned()
        .collect();
    if !missing.is_empty() {
        return Err(Failure::NotFound(missing));
    }
    keys.iter()
        .map(|key| {
            let value = match &data[key] {
                Value::String(value) => Secret::String(value.clone()),
                Value::Object(value) if value.len() == 1 => {
                    let bytes = value
                        .get("base64")
                        .and_then(Value::as_str)
                        .and_then(|s| STANDARD.decode(s).ok())
                        .ok_or(Failure::Invalid(
                            "binary secret must be an object containing only a valid base64 string",
                        ))?;
                    Secret::Bytes(bytes)
                }
                _ => {
                    return Err(Failure::Invalid(
                        "secret field must be a string or a base64 object",
                    ))
                }
            };
            Ok((key.clone(), value))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn debug_does_not_disclose_text_or_binary_secrets() {
        assert_eq!(
            format!("{:?}", Secret::String("private-value".into())),
            "String([redacted])"
        );
        assert_eq!(
            format!("{:?}", Secret::Bytes(b"private-key".to_vec())),
            "Bytes([redacted])"
        );
    }
    fn config() -> Config {
        Config::parse(&BTreeMap::from([
            ("address".into(), "https://bao.example:8200".into()),
            ("token".into(), "test".into()),
        ]))
        .unwrap()
    }
    #[test]
    fn owner_scoping_requires_all_fields_and_matching_namespace() {
        let config = config();
        assert_eq!(
            config.document_path("billing", None),
            Err(Failure::AccessDenied)
        );
        for uid in ["first", "second"] {
            let owner = Owner {
                namespace: "billing",
                kind: "WorkloadDeployment",
                name: "api",
                uid,
            };
            assert_eq!(
                config.document_path("billing", Some(owner)).unwrap(),
                format!("/v1/secret/data/wasmcloud/billing/WorkloadDeployment/api/{uid}")
            );
        }
        for bad in ["", ".", "..", "a/b", "a%2fb", "a?x", "a#x", "a\\b"] {
            assert_eq!(
                config.document_path(
                    "billing",
                    Some(Owner {
                        namespace: "billing",
                        kind: "WorkloadDeployment",
                        name: bad,
                        uid: "uid"
                    })
                ),
                Err(Failure::AccessDenied)
            );
        }
        assert_eq!(
            config.document_path(
                "other",
                Some(Owner {
                    namespace: "billing",
                    kind: "WorkloadDeployment",
                    name: "api",
                    uid: "uid"
                })
            ),
            Err(Failure::AccessDenied)
        );
    }
    #[test]
    fn config_rejects_unsafe_urls_and_headers() {
        for address in [
            "https://user:pass@bao",
            "https://bao/path",
            "https://bao?x",
            "https://bao#x",
            "ftp://bao",
            "http://bao",
        ] {
            assert!(Config::parse(&BTreeMap::from([
                ("address".into(), address.into()),
                ("token".into(), "test".into())
            ]))
            .is_err());
        }
        for (key, value) in [
            ("token", "secret\r\nX: bad"),
            ("namespace", "a\nb"),
            ("mount", "a/../b"),
            ("prefix", "a%2Fb"),
            ("timeout-ms", "0"),
            ("timeout-ms", "30001"),
        ] {
            let values = BTreeMap::from([
                ("address".into(), "https://bao".into()),
                ("token".into(), "test".into()),
                (key.into(), value.into()),
            ]);
            assert!(Config::parse(&values).is_err());
        }
    }
    #[test]
    fn all_or_nothing_fields_and_binary_values() {
        let keys = vec!["password".into(), "key".into()];
        let body = br#"{"data":{"data":{"password":"test-value","key":{"base64":"AP8="},"extra":"never returned"}}}"#;
        assert_eq!(
            decode(200, body, &keys),
            Ok(vec![
                ("password".into(), Secret::String("test-value".into())),
                ("key".into(), Secret::Bytes(vec![0, 255]))
            ])
        );
        assert_eq!(
            decode(200, body, &["password".into(), "missing".into()]),
            Err(Failure::NotFound(vec!["missing".into()]))
        );
        for body in [
            br#"{"data":{"data":{"key":42}}}"#.as_slice(),
            br#"{"data":{"data":{"key":{"base64":"secret-invalid"}}}}"#,
        ] {
            let error = decode(200, body, &["key".into()]).unwrap_err();
            assert!(!format!("{error:?}").contains("secret-invalid"));
        }
    }
    #[test]
    fn status_mapping_does_not_disclose_backend_errors() {
        for status in [301, 400, 401, 403, 404, 429, 500, 503] {
            let result = decode(status, b"private backend details", &["password".into()]);
            assert!(result.is_err());
            assert!(!format!("{result:?}").contains("private backend"));
        }
        assert_eq!(decode(403, b"", &[]), Err(Failure::AccessDenied));
        assert_eq!(decode(503, b"", &[]), Err(Failure::Unavailable));
    }
    #[test]
    fn catalog_keys_cannot_change_document_path() {
        for keys in [
            vec!["../other".into()],
            vec!["key".into(), "key".into()],
            vec!["%2f".into()],
        ] {
            assert!(validate_keys(&keys).is_err());
        }
    }
}
