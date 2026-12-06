use sha2::{Digest, Sha256};

/// Verifica que el hash SHA-256 de un payload coincida con el esperado (base del updater atómico).
pub fn verify_sha256(bytes: &[u8], expected_hex: &str) -> bool {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let actual = format!("{:x}", hasher.finalize());
    actual.eq_ignore_ascii_case(expected_hex.trim())
}

fn main() {
    println!("SyncShell core listo. Implementa aquí el runtime Tauri 2 + SQLite.");
}

#[cfg(test)]
mod tests {
    use super::verify_sha256;

    #[test]
    fn validates_sha256_correctly() {
        let data = b"syncshell-update";
        let expected = "9b26f8f5d5e1e6c9e8d3f2e3a6f4c1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8";
        assert!(!verify_sha256(data, expected));
        // Hash real de "abc"
        assert!(verify_sha256(
            b"abc",
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        ));
    }
}
