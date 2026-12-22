//! O5LOGON password authentication.
//!
//! The O5LOGON logic is written against [`Provider`], so every primitive can
//! come from the caller (for example a FIPS 140-3 validated module or an HSM)
//! through [`generate_verifier_with`], [`verify_server_response_with`] and
//! [`encrypt_change_password_pair_with`].
//!
//! The default-on `rustcrypto` feature adds [`RustCryptoProvider`] and the
//! provider-less [`generate_verifier`], [`verify_server_response`] and
//! [`encrypt_change_password_pair`], which use it. With
//! `default-features = false` this crate links no cryptographic
//! implementation at all.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use hex::FromHex;

use crate::thin::{TNS_VERIFIER_TYPE_11G_1, TNS_VERIFIER_TYPE_11G_2, TNS_VERIFIER_TYPE_12C};
use crate::{ProtocolError, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EncryptedPassword {
    pub session_key: String,
    pub speedy_key: Option<String>,
    pub password: String,
    pub combo_key: Vec<u8>,
}

/// The cryptographic primitives O5LOGON needs.
///
/// AES is AES-256 in CBC mode with an all-zero IV and no padding: `data` is
/// always a whole number of 16-byte blocks and is transformed in place.
///
/// [`sha1`](Provider::sha1) is only used by the 11g verifier and
/// [`md5`](Provider::md5) only by the 48-byte (pre-12c) session-key branch.
/// Their default implementations report the primitive as not offered, so a
/// provider that leaves them out makes those logins fail with
/// [`ProtocolError::CryptoUnavailable`]. A provider reports its own failures
/// with [`ProtocolError::CryptoFailed`].
pub trait Provider {
    /// Fill `buf` with cryptographically secure random bytes.
    fn fill_random(&self, buf: &mut [u8]) -> Result<()>;

    /// SHA-512 over the concatenation of `parts`.
    fn sha512(&self, parts: &[&[u8]]) -> Result<[u8; 64]>;

    /// PBKDF2-HMAC-SHA512 of `password` and `salt`, filling `out`.
    fn pbkdf2_hmac_sha512(
        &self,
        password: &[u8],
        salt: &[u8],
        iterations: u32,
        out: &mut [u8],
    ) -> Result<()>;

    /// AES-256-CBC encrypt `data` in place (zero IV, no padding).
    fn aes256_cbc_encrypt(&self, key: &[u8; 32], data: &mut [u8]) -> Result<()>;

    /// AES-256-CBC decrypt `data` in place (zero IV, no padding).
    fn aes256_cbc_decrypt(&self, key: &[u8; 32], data: &mut [u8]) -> Result<()>;

    /// SHA-1 over the concatenation of `parts` (11g verifiers only).
    fn sha1(&self, parts: &[&[u8]]) -> Result<[u8; 20]> {
        let _ = parts;
        Err(ProtocolError::CryptoUnavailable("SHA-1"))
    }

    /// MD5 over the concatenation of `parts` (48-byte session keys only).
    fn md5(&self, parts: &[&[u8]]) -> Result<[u8; 16]> {
        let _ = parts;
        Err(ProtocolError::CryptoUnavailable("MD5"))
    }
}

/// [`Provider`] backed by the RustCrypto crates and the OS random source.
#[cfg(feature = "rustcrypto")]
#[derive(Clone, Copy, Debug, Default)]
pub struct RustCryptoProvider;

#[cfg(feature = "rustcrypto")]
impl Provider for RustCryptoProvider {
    fn fill_random(&self, buf: &mut [u8]) -> Result<()> {
        use rand::RngCore;
        rand::rngs::OsRng.fill_bytes(buf);
        Ok(())
    }

    fn sha512(&self, parts: &[&[u8]]) -> Result<[u8; 64]> {
        use sha2::Digest;
        let mut hasher = sha2::Sha512::new();
        parts.iter().for_each(|part| hasher.update(part));
        let mut out = [0u8; 64];
        out.copy_from_slice(&hasher.finalize());
        Ok(out)
    }

    fn pbkdf2_hmac_sha512(
        &self,
        password: &[u8],
        salt: &[u8],
        iterations: u32,
        out: &mut [u8],
    ) -> Result<()> {
        pbkdf2::pbkdf2_hmac::<sha2::Sha512>(password, salt, iterations, out);
        Ok(())
    }

    fn aes256_cbc_encrypt(&self, key: &[u8; 32], data: &mut [u8]) -> Result<()> {
        use aes::cipher::{generic_array::GenericArray, BlockEncrypt, KeyInit};
        ensure_block_aligned(data)?;
        let cipher = aes::Aes256::new(key.into());
        let mut previous = [0u8; 16];
        for block in data.chunks_exact_mut(16) {
            for (byte, prev) in block.iter_mut().zip(previous) {
                *byte ^= prev;
            }
            let block = GenericArray::from_mut_slice(block);
            cipher.encrypt_block(block);
            previous.copy_from_slice(block);
        }
        Ok(())
    }

    fn aes256_cbc_decrypt(&self, key: &[u8; 32], data: &mut [u8]) -> Result<()> {
        use aes::cipher::{generic_array::GenericArray, BlockDecrypt, KeyInit};
        ensure_block_aligned(data)?;
        let cipher = aes::Aes256::new(key.into());
        let mut previous = [0u8; 16];
        for block in data.chunks_exact_mut(16) {
            let mut current = [0u8; 16];
            current.copy_from_slice(block);
            cipher.decrypt_block(GenericArray::from_mut_slice(block));
            for (byte, prev) in block.iter_mut().zip(previous) {
                *byte ^= prev;
            }
            previous = current;
        }
        Ok(())
    }

    fn sha1(&self, parts: &[&[u8]]) -> Result<[u8; 20]> {
        use sha1::Digest;
        let mut hasher = sha1::Sha1::new();
        parts.iter().for_each(|part| hasher.update(part));
        let mut out = [0u8; 20];
        out.copy_from_slice(&hasher.finalize());
        Ok(out)
    }

    fn md5(&self, parts: &[&[u8]]) -> Result<[u8; 16]> {
        use md5::Digest;
        let mut hasher = md5::Md5::new();
        parts.iter().for_each(|part| hasher.update(part));
        let mut out = [0u8; 16];
        out.copy_from_slice(&hasher.finalize());
        Ok(out)
    }
}

/// [`generate_verifier_with`] over [`RustCryptoProvider`].
#[cfg(feature = "rustcrypto")]
pub fn generate_verifier(
    password: &[u8],
    session_data: &BTreeMap<String, String>,
    verifier_type: u32,
) -> Result<EncryptedPassword> {
    generate_verifier_with(&RustCryptoProvider, password, session_data, verifier_type)
}

/// Build the O5LOGON phase-two credentials from the server's phase-one
/// session data, using `provider` for every cryptographic operation.
pub fn generate_verifier_with<P: Provider + ?Sized>(
    provider: &P,
    password: &[u8],
    session_data: &BTreeMap<String, String>,
    verifier_type: u32,
) -> Result<EncryptedPassword> {
    let verifier_data = decode_session_hex(session_data, "AUTH_VFR_DATA")?;
    let (key_len, password_hash, password_key) = match verifier_type {
        TNS_VERIFIER_TYPE_12C => {
            let iterations = parse_session_u32(session_data, "AUTH_PBKDF2_VGEN_COUNT")?;
            let mut salt = verifier_data.clone();
            salt.extend_from_slice(b"AUTH_PBKDF2_SPEEDY_KEY");
            let mut password_key = [0u8; 64];
            provider.pbkdf2_hmac_sha512(password, &salt, iterations, &mut password_key)?;
            let hash = provider.sha512(&[&password_key, &verifier_data])?;
            (32usize, hash[..32].to_vec(), Some(password_key.to_vec()))
        }
        TNS_VERIFIER_TYPE_11G_1 | TNS_VERIFIER_TYPE_11G_2 => {
            let mut hash = provider.sha1(&[password, &verifier_data])?.to_vec();
            hash.extend_from_slice(&[0, 0, 0, 0]);
            (24usize, hash, None)
        }
        other => {
            return Err(ProtocolError::UnsupportedVerifier {
                verifier_type: other,
            })
        }
    };

    let encoded_server_key = decode_session_hex(session_data, "AUTH_SESSKEY")?;
    let session_key_part_a = decrypt_cbc_raw(provider, &password_hash, &encoded_server_key)?;
    let mut session_key_part_b = vec![0u8; session_key_part_a.len()];
    provider.fill_random(&mut session_key_part_b)?;
    let encoded_client_key = encrypt_cbc(provider, &password_hash, &session_key_part_b, false)?;

    let (session_key, combo_key) = if session_key_part_a.len() == 48 {
        let session_key = hex_upper_truncated(&encoded_client_key, 96);
        let mut mixed = [0u8; 24];
        for ix in 16..40 {
            mixed[ix - 16] = session_key_part_a[ix] ^ session_key_part_b[ix];
        }
        let mut combo = provider.md5(&[&mixed[..16]])?.to_vec();
        combo.extend_from_slice(&provider.md5(&[&mixed[16..]])?);
        combo.truncate(key_len);
        (session_key, combo)
    } else {
        let session_key = hex_upper_truncated(&encoded_client_key, 64);
        let salt = decode_session_hex(session_data, "AUTH_PBKDF2_CSK_SALT")?;
        let iterations = parse_session_u32(session_data, "AUTH_PBKDF2_SDER_COUNT")?;
        if session_key_part_a.len() < key_len || session_key_part_b.len() < key_len {
            return Err(ProtocolError::TtcDecode("session key too short"));
        }
        let mut temp_key = session_key_part_b[..key_len].to_vec();
        temp_key.extend_from_slice(&session_key_part_a[..key_len]);
        let temp_key_hex = hex_upper(&temp_key);
        let mut combo_key = vec![0u8; key_len];
        provider.pbkdf2_hmac_sha512(temp_key_hex.as_bytes(), &salt, iterations, &mut combo_key)?;
        (session_key, combo_key)
    };

    let speedy_key = if matches!(verifier_type, TNS_VERIFIER_TYPE_12C) {
        let password_key =
            password_key.ok_or(ProtocolError::TtcDecode("missing 12c password key"))?;
        let mut salt = [0u8; 16];
        provider.fill_random(&mut salt)?;
        let mut plain = salt.to_vec();
        plain.extend_from_slice(&password_key);
        let encrypted = encrypt_cbc(provider, &combo_key, &plain, false)?;
        Some(hex_upper_truncated(&encrypted, 160))
    } else {
        None
    };

    let mut salt = [0u8; 16];
    provider.fill_random(&mut salt)?;
    let mut password_with_salt = salt.to_vec();
    password_with_salt.extend_from_slice(password);
    let encrypted_password = encrypt_cbc(provider, &combo_key, &password_with_salt, false)?;

    Ok(EncryptedPassword {
        session_key,
        speedy_key,
        password: hex_upper(&encrypted_password),
        combo_key,
    })
}

/// [`encrypt_change_password_pair_with`] over [`RustCryptoProvider`].
#[cfg(feature = "rustcrypto")]
pub fn encrypt_change_password_pair(
    combo_key: &[u8],
    old_password: &[u8],
    new_password: &[u8],
) -> Result<(String, String)> {
    encrypt_change_password_pair_with(&RustCryptoProvider, combo_key, old_password, new_password)
}

/// Encrypt the old/new password pair with the session combo key for the
/// change-password call (reference messages/auth.pyx `_encrypt_passwords`:
/// one shared random salt, AES-CBC under `_combo_key`, upper-hex encoding).
pub fn encrypt_change_password_pair_with<P: Provider + ?Sized>(
    provider: &P,
    combo_key: &[u8],
    old_password: &[u8],
    new_password: &[u8],
) -> Result<(String, String)> {
    let mut salt = [0u8; 16];
    provider.fill_random(&mut salt)?;
    let mut old_with_salt = salt.to_vec();
    old_with_salt.extend_from_slice(old_password);
    let encrypted_old = encrypt_cbc(provider, combo_key, &old_with_salt, false)?;
    let mut new_with_salt = salt.to_vec();
    new_with_salt.extend_from_slice(new_password);
    let encrypted_new = encrypt_cbc(provider, combo_key, &new_with_salt, false)?;
    Ok((hex_upper(&encrypted_old), hex_upper(&encrypted_new)))
}

/// [`verify_server_response_with`] over [`RustCryptoProvider`].
#[cfg(feature = "rustcrypto")]
pub fn verify_server_response(
    combo_key: &[u8],
    session_data: &BTreeMap<String, String>,
) -> Result<()> {
    verify_server_response_with(&RustCryptoProvider, combo_key, session_data)
}

/// Check the server's `AUTH_SVR_RESPONSE` against the session combo key.
pub fn verify_server_response_with<P: Provider + ?Sized>(
    provider: &P,
    combo_key: &[u8],
    session_data: &BTreeMap<String, String>,
) -> Result<()> {
    let Some(response_hex) = session_data.get("AUTH_SVR_RESPONSE") else {
        return Err(ProtocolError::InvalidServerResponse);
    };
    let encoded_response =
        Vec::from_hex(response_hex).map_err(|_| ProtocolError::InvalidServerResponse)?;
    let response = decrypt_cbc_raw(provider, combo_key, &encoded_response)?;
    if response.get(16..32) == Some(b"SERVER_TO_CLIENT") {
        Ok(())
    } else {
        Err(ProtocolError::InvalidServerResponse)
    }
}

fn decode_session_hex(
    session_data: &BTreeMap<String, String>,
    key: &'static str,
) -> Result<Vec<u8>> {
    let value = session_data
        .get(key)
        .ok_or(ProtocolError::MissingAuthParameter { key })?;
    Vec::from_hex(value).map_err(|_| ProtocolError::MissingAuthParameter { key })
}

fn parse_session_u32(session_data: &BTreeMap<String, String>, key: &'static str) -> Result<u32> {
    session_data
        .get(key)
        .ok_or(ProtocolError::MissingAuthParameter { key })?
        .parse()
        .map_err(|_| ProtocolError::MissingAuthParameter { key })
}

fn aes256_key(key: &[u8]) -> Result<&[u8; 32]> {
    key.try_into().map_err(|_| ProtocolError::InvalidAesKey)
}

fn ensure_block_aligned(data: &[u8]) -> Result<()> {
    if data.len().is_multiple_of(16) {
        Ok(())
    } else {
        Err(ProtocolError::TtcDecode(
            "AES-CBC ciphertext length is not block aligned",
        ))
    }
}

fn encrypt_cbc<P: Provider + ?Sized>(
    provider: &P,
    key: &[u8],
    plain_text: &[u8],
    zeros: bool,
) -> Result<Vec<u8>> {
    let mut data = plain_text.to_vec();
    let pad_len = 16 - (data.len() % 16);
    if zeros {
        data.extend(std::iter::repeat_n(0, pad_len));
    } else {
        data.extend(std::iter::repeat_n(pad_len as u8, pad_len));
    }
    provider.aes256_cbc_encrypt(aes256_key(key)?, &mut data)?;
    Ok(data)
}

fn decrypt_cbc_raw<P: Provider + ?Sized>(
    provider: &P,
    key: &[u8],
    encrypted_text: &[u8],
) -> Result<Vec<u8>> {
    ensure_block_aligned(encrypted_text)?;
    let key = aes256_key(key)?;
    let mut out = encrypted_text.to_vec();
    provider.aes256_cbc_decrypt(key, &mut out)?;
    Ok(out)
}

fn hex_upper(bytes: &[u8]) -> String {
    hex::encode_upper(bytes)
}

fn hex_upper_truncated(bytes: &[u8], chars: usize) -> String {
    let mut text = hex_upper(bytes);
    text.truncate(chars);
    text
}

#[cfg(all(test, feature = "rustcrypto"))]
mod tests {
    use super::*;

    // This module had zero tests before H5: every error variant this file can
    // raise (MissingAuthParameter, UnsupportedVerifier, InvalidAesKey,
    // InvalidServerResponse) is server-response-driven — a hostile or buggy
    // listener controls `session_data`, so a missing/malformed AUTH_* key must
    // fail closed with the right typed error, never panic.

    #[test]
    fn generate_verifier_rejects_missing_auth_vfr_data() {
        let session_data = std::collections::BTreeMap::new();
        let err = generate_verifier(b"password", &session_data, TNS_VERIFIER_TYPE_12C)
            .expect_err("missing AUTH_VFR_DATA must be rejected");
        assert!(
            matches!(
                err,
                ProtocolError::MissingAuthParameter {
                    key: "AUTH_VFR_DATA"
                }
            ),
            "got {err:?}"
        );
    }

    #[test]
    fn generate_verifier_rejects_non_hex_auth_vfr_data() {
        let mut session_data = std::collections::BTreeMap::new();
        session_data.insert("AUTH_VFR_DATA".to_string(), "not-hex!!".to_string());
        let err = generate_verifier(b"password", &session_data, TNS_VERIFIER_TYPE_12C)
            .expect_err("non-hex AUTH_VFR_DATA must be rejected");
        assert!(
            matches!(
                err,
                ProtocolError::MissingAuthParameter {
                    key: "AUTH_VFR_DATA"
                }
            ),
            "got {err:?}"
        );
    }

    #[test]
    fn generate_verifier_rejects_unsupported_verifier_type() {
        let mut session_data = std::collections::BTreeMap::new();
        session_data.insert("AUTH_VFR_DATA".to_string(), "aabbcc".to_string());
        let bogus_verifier_type = 0x9999;
        let err = generate_verifier(b"password", &session_data, bogus_verifier_type)
            .expect_err("unknown verifier type must be rejected");
        assert!(
            matches!(
                err,
                ProtocolError::UnsupportedVerifier {
                    verifier_type: 0x9999
                }
            ),
            "got {err:?}"
        );
    }

    #[test]
    fn verify_server_response_rejects_missing_auth_svr_response() {
        let session_data = std::collections::BTreeMap::new();
        let err = verify_server_response(&[0u8; 32], &session_data)
            .expect_err("missing AUTH_SVR_RESPONSE must be rejected");
        assert!(
            matches!(err, ProtocolError::InvalidServerResponse),
            "got {err:?}"
        );
    }

    #[test]
    fn verify_server_response_rejects_non_hex_auth_svr_response() {
        let mut session_data = std::collections::BTreeMap::new();
        session_data.insert("AUTH_SVR_RESPONSE".to_string(), "zz-not-hex".to_string());
        let err = verify_server_response(&[0u8; 32], &session_data)
            .expect_err("non-hex AUTH_SVR_RESPONSE must be rejected");
        assert!(
            matches!(err, ProtocolError::InvalidServerResponse),
            "got {err:?}"
        );
    }

    #[test]
    fn verify_server_response_rejects_content_mismatch() {
        // A server response that decrypts cleanly under the shared combo key
        // but does not carry the "SERVER_TO_CLIENT" marker at bytes 16..32
        // must still be rejected — a server that can complete the handshake
        // crypto but skips the marker (or a MITM without the key trying
        // garbage) does not get treated as verified.
        let combo_key = [0x42u8; 32];
        let plain = b"0123456789ABCDEFNOT_SERVER_RESP!"; // 33 bytes; [16..32] != marker
        let ciphertext =
            encrypt_cbc(&RustCryptoProvider, &combo_key, plain, true).expect("encrypt fixture");
        let mut session_data = std::collections::BTreeMap::new();
        session_data.insert("AUTH_SVR_RESPONSE".to_string(), hex_upper(&ciphertext));
        let err = verify_server_response(&combo_key, &session_data)
            .expect_err("mismatched server response content must be rejected");
        assert!(
            matches!(err, ProtocolError::InvalidServerResponse),
            "got {err:?}"
        );
    }

    #[test]
    fn verify_server_response_accepts_the_matching_marker() {
        // Positive control for the mismatch test above: proves the assertion
        // is discriminating (the marker really does flip the outcome) rather
        // than `verify_server_response` always failing.
        let combo_key = [0x24u8; 32];
        let mut plain = vec![0u8; 16];
        plain.extend_from_slice(b"SERVER_TO_CLIENT");
        let ciphertext =
            encrypt_cbc(&RustCryptoProvider, &combo_key, &plain, true).expect("encrypt fixture");
        let mut session_data = std::collections::BTreeMap::new();
        session_data.insert("AUTH_SVR_RESPONSE".to_string(), hex_upper(&ciphertext));
        verify_server_response(&combo_key, &session_data)
            .expect("matching marker must be accepted");
    }

    #[test]
    fn decrypt_cbc_raw_rejects_wrong_length_aes_key() {
        // AES-256 requires an exact 32-byte key; a combo key of any other
        // length (corrupted derivation, or a hostile/buggy server driving
        // this path with unexpected session data) must fail closed with a
        // typed error instead of panicking inside the `aes` crate.
        let short_key = [0u8; 10];
        let block_aligned_ciphertext = [0u8; 16];
        let err = decrypt_cbc_raw(&RustCryptoProvider, &short_key, &block_aligned_ciphertext)
            .expect_err("wrong-length AES key must be rejected");
        assert!(matches!(err, ProtocolError::InvalidAesKey), "got {err:?}");
    }
}

#[cfg(test)]
mod provider_tests {
    use std::cell::Cell;

    use super::*;

    /// A deliberately non-standard provider: if any O5LOGON step used a
    /// primitive other than the provider's, the round trip below would break.
    #[derive(Default)]
    struct ToyProvider {
        counter: Cell<u8>,
    }

    fn mix(seed: u8, parts: &[&[u8]]) -> u8 {
        parts
            .iter()
            .flat_map(|part| part.iter())
            .fold(seed, |acc, byte| acc.wrapping_mul(31).wrapping_add(*byte))
    }

    impl Provider for ToyProvider {
        fn fill_random(&self, buf: &mut [u8]) -> Result<()> {
            for byte in buf {
                self.counter.set(self.counter.get().wrapping_add(1));
                *byte = self.counter.get();
            }
            Ok(())
        }

        fn sha512(&self, parts: &[&[u8]]) -> Result<[u8; 64]> {
            Ok(std::array::from_fn(|ix| mix(ix as u8, parts)))
        }

        fn pbkdf2_hmac_sha512(
            &self,
            password: &[u8],
            salt: &[u8],
            iterations: u32,
            out: &mut [u8],
        ) -> Result<()> {
            for (ix, byte) in out.iter_mut().enumerate() {
                *byte = mix(ix as u8, &[password, salt]) ^ iterations as u8;
            }
            Ok(())
        }

        fn aes256_cbc_encrypt(&self, key: &[u8; 32], data: &mut [u8]) -> Result<()> {
            data.iter_mut()
                .enumerate()
                .for_each(|(ix, byte)| *byte ^= key[ix % 32]);
            Ok(())
        }

        fn aes256_cbc_decrypt(&self, key: &[u8; 32], data: &mut [u8]) -> Result<()> {
            self.aes256_cbc_encrypt(key, data)
        }
    }

    fn session_data(entries: &[(&str, String)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(key, value)| (key.to_string(), value.clone()))
            .collect()
    }

    /// Play the server side of a 12c O5LOGON exchange with `provider` and
    /// check that the client output decrypts to the password.
    fn assert_12c_round_trip<P: Provider>(provider: &P) {
        let password = b"tiger";
        let verifier_data = [0x11u8; 16];
        let mut speedy_salt = verifier_data.to_vec();
        speedy_salt.extend_from_slice(b"AUTH_PBKDF2_SPEEDY_KEY");
        let mut password_key = [0u8; 64];
        provider
            .pbkdf2_hmac_sha512(password, &speedy_salt, 4096, &mut password_key)
            .unwrap();
        let password_hash = provider.sha512(&[&password_key, &verifier_data]).unwrap();
        let password_hash: &[u8; 32] = password_hash[..32].try_into().unwrap();

        let server_key = [0x5au8; 32];
        let mut encoded_server_key = server_key;
        provider
            .aes256_cbc_encrypt(password_hash, &mut encoded_server_key)
            .unwrap();
        let csk_salt = [0x22u8; 16];
        let data = session_data(&[
            ("AUTH_VFR_DATA", hex_upper(&verifier_data)),
            ("AUTH_PBKDF2_VGEN_COUNT", "4096".to_string()),
            ("AUTH_SESSKEY", hex_upper(&encoded_server_key)),
            ("AUTH_PBKDF2_CSK_SALT", hex_upper(&csk_salt)),
            ("AUTH_PBKDF2_SDER_COUNT", "3".to_string()),
        ]);

        let out = generate_verifier_with(provider, password, &data, TNS_VERIFIER_TYPE_12C).unwrap();

        let mut client_key = Vec::from_hex(&out.session_key).unwrap();
        provider
            .aes256_cbc_decrypt(password_hash, &mut client_key)
            .unwrap();
        let mut temp_key = client_key.clone();
        temp_key.extend_from_slice(&server_key);
        let mut combo_key = [0u8; 32];
        provider
            .pbkdf2_hmac_sha512(
                hex_upper(&temp_key).as_bytes(),
                &csk_salt,
                3,
                &mut combo_key,
            )
            .unwrap();
        assert_eq!(out.combo_key, combo_key);

        let mut plain = Vec::from_hex(&out.password).unwrap();
        provider.aes256_cbc_decrypt(&combo_key, &mut plain).unwrap();
        assert_eq!(&plain[16..16 + password.len()], password);

        let mut response = [0u8; 32];
        response[16..].copy_from_slice(b"SERVER_TO_CLIENT");
        provider
            .aes256_cbc_encrypt(&combo_key, &mut response)
            .unwrap();
        let reply = session_data(&[("AUTH_SVR_RESPONSE", hex_upper(&response))]);
        verify_server_response_with(provider, &combo_key, &reply).unwrap();

        let (old, new) =
            encrypt_change_password_pair_with(provider, &combo_key, b"tiger", b"lion").unwrap();
        let mut old = Vec::from_hex(old).unwrap();
        provider.aes256_cbc_decrypt(&combo_key, &mut old).unwrap();
        assert_eq!(&old[16..21], b"tiger");
        let mut new = Vec::from_hex(new).unwrap();
        provider.aes256_cbc_decrypt(&combo_key, &mut new).unwrap();
        assert_eq!(&new[16..20], b"lion");
    }

    #[test]
    fn login_uses_only_the_caller_provider() {
        assert_12c_round_trip(&ToyProvider::default());
    }

    #[cfg(feature = "rustcrypto")]
    #[test]
    fn login_round_trips_over_rustcrypto() {
        assert_12c_round_trip(&RustCryptoProvider);
    }

    #[test]
    fn md5_session_key_needs_a_provider_that_offers_md5() {
        let data = session_data(&[
            ("AUTH_VFR_DATA", hex_upper(&[0x11u8; 16])),
            ("AUTH_PBKDF2_VGEN_COUNT", "4096".to_string()),
            ("AUTH_SESSKEY", hex_upper(&[0x33u8; 48])),
        ]);
        let err = generate_verifier_with(
            &ToyProvider::default(),
            b"tiger",
            &data,
            TNS_VERIFIER_TYPE_12C,
        )
        .expect_err("a 48-byte session key needs MD5");
        assert!(
            matches!(err, ProtocolError::CryptoUnavailable("MD5")),
            "got {err:?}"
        );
    }

    #[test]
    fn eleven_g_verifier_needs_a_provider_that_offers_sha1() {
        let data = session_data(&[("AUTH_VFR_DATA", hex_upper(&[0x11u8; 16]))]);
        let err = generate_verifier_with(
            &ToyProvider::default(),
            b"tiger",
            &data,
            TNS_VERIFIER_TYPE_11G_1,
        )
        .expect_err("an 11g verifier needs SHA-1");
        assert!(
            matches!(err, ProtocolError::CryptoUnavailable("SHA-1")),
            "got {err:?}"
        );
    }

    #[cfg(feature = "rustcrypto")]
    #[test]
    fn rustcrypto_provider_matches_known_answers() {
        // FIPS 180-4 SHA-512("abc").
        let digest = RustCryptoProvider.sha512(&[b"a", b"bc"]).unwrap();
        assert_eq!(
            hex_upper(&digest),
            "DDAF35A193617ABACC417349AE20413112E6FA4E89A97EA20A9EEEE64B55D39A\
             2192992A274FC1A836BA3C23A3FEEBBD454D4423643CE80E2A9AC94FA54CA49F"
        );
        // NIST SP 800-38A F.2.5 (CBC-AES256), first block. The vector's IV is
        // folded into the plaintext because this provider uses a zero IV.
        let key: [u8; 32] =
            Vec::from_hex("603DEB1015CA71BE2B73AEF0857D77811F352C073B6108D72D9810A30914DFF4")
                .unwrap()
                .try_into()
                .unwrap();
        let mut block = Vec::from_hex("6BC1BEE22E409F96E93D7E117393172A").unwrap();
        block
            .iter_mut()
            .zip(0u8..)
            .for_each(|(byte, iv)| *byte ^= iv);
        RustCryptoProvider
            .aes256_cbc_encrypt(&key, &mut block)
            .unwrap();
        assert_eq!(hex_upper(&block), "F58C4C04D6E5F1BA779EABFB5F7BFBD6");
        RustCryptoProvider
            .aes256_cbc_decrypt(&key, &mut block)
            .unwrap();
        assert_eq!(hex_upper(&block), "6BC0BCE12A459991E134741A7F9E1925");
    }
}
