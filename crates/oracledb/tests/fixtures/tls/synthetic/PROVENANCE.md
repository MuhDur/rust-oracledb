# Synthetic TLS wallet fixtures (lab-only)

Fictional subject `CN=oracle-test.invalid, O=Oracle Synthetic Test, C=US`.
Password for encrypted artifacts: `oracle-test-wallet-16` (16 bytes, SSO-friendly).

**Do not use in production.** Committed bytes are authoritative; PKCS#12 salt/IV vary per
generation, so tests assert decrypt semantics (key/cert/DN), not byte identity.

## Regenerate

```bash
./scripts/gen_test_wallets.sh
# optional override:
SYNTHETIC_WALLET_PASSWORD='oracle-test-wallet-16' ./scripts/gen_test_wallets.sh
```

Requires **OpenSSL 3.x** with the **legacy** provider enabled for `ewallet_3des_openssl.p12`.

## Commands (OpenSSL 3.5.5 validated)

| Artifact | Command |
|----------|---------|
| `ca.pem` | `openssl req -new -x509 -days 3650 -key ca.key -out ca.pem -subj "/CN=oracle-test.invalid/..."` |
| `ewallet.pem` | `cat server.pem server.key` |
| `ewallet_encrypted.pem` | `openssl rsa -aes256 -passout pass:oracle-test-wallet-16` + concat with cert |
| `ewallet.p12` | `openssl pkcs12 -export -inkey server.key -in server.pem -certfile ca.pem -passout pass:oracle-test-wallet-16` |
| `ewallet_3des_openssl.p12` | `openssl pkcs12 -export -legacy -certpbe PBE-SHA1-3DES -keypbe PBE-SHA1-3DES ...` (OID `1.2.840.113549.1.12.1.3`) |
| `ewallet_pkcs8_3des.pem` | The same throwaway leaf followed by `openssl pkcs8 -topk8 -v1 PBE-SHA1-3DES` applied to its key. |
| `ewallet_rc2_40.p12` | The same leaf, key and CA exported with `-legacy -certpbe PBE-SHA1-RC2-40 -keypbe PBE-SHA1-3DES` for the unsupported-OID test. |

## `cwallet.sso`

The loopback auto-login test uses `../cwallet.sso`, which wraps the synthetic
ExampleDB leaf and CA documented in `docs/TLS_SETUP.md`.

## Tests

The protocol tests in `tls_wallet.rs` cover parsing. The driver tests in
`tls_handshake.rs` load each form in isolation and verify the client leaf on the wire.
