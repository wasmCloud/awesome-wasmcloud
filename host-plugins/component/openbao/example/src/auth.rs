use subtle::ConstantTimeEq;

/// Accept one Bearer credential and compare its secret bytes in constant time.
/// Duplicate headers and empty configured credentials fail closed.
pub fn authorized(headers: &[Vec<u8>], secret: &[u8]) -> bool {
    if secret.is_empty() || headers.len() != 1 {
        return false;
    }
    let header = &headers[0];
    if header.len() < 7 || !header[..7].eq_ignore_ascii_case(b"Bearer ") {
        return false;
    }
    bool::from(header[7..].ct_eq(secret))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_the_configured_credential() {
        for value in [b"Bearer test-key".as_slice(), b"bearer test-key"] {
            assert!(authorized(&[value.to_vec()], b"test-key"));
        }
    }

    #[test]
    fn missing_wrong_and_ambiguous_credentials_fail_closed() {
        assert!(!authorized(&[], b"test-key"));
        for value in [
            "",
            "Bearer ",
            "Basic test-key",
            "Bearer wrong-key",
            "Bearer test-key-extra",
        ] {
            assert!(!authorized(&[value.as_bytes().to_vec()], b"test-key"));
        }
        assert!(!authorized(
            &[b"Bearer test-key".to_vec(), b"Bearer test-key".to_vec()],
            b"test-key"
        ));
        assert!(!authorized(&[b"Bearer ".to_vec()], b""));
    }
}
