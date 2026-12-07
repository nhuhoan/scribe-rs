use anyhow::{bail, Result};
use openssl::{pkey::PKey, x509::X509};

/// tonic 0.11/rustls 0.22 can accept empty PEM chains or mismatched identities
/// at configuration time, only failing later during the handshake.
pub fn validate_identity(cert: &[u8], key: &[u8]) -> Result<()> {
    let chain = X509::stack_from_pem(cert)?;
    let Some(leaf) = chain.first() else {
        bail!("TLS certificate chain is empty");
    };
    let key = PKey::private_key_from_pem(key)?;
    if !leaf.public_key()?.public_eq(&key) {
        bail!("TLS certificate and private key do not match");
    }
    Ok(())
}
