# oraclemcp-driver-cx

`oraclemcp-driver-cx` is the maintained primary Oracle Database driver for
[oraclemcp](https://github.com/MuhDur/oraclemcp). It is an independent,
pure-Rust thin driver built on [asupersync](https://crates.io/crates/asupersync).
Connections speak Oracle's TNS/TTC protocol directly, without Oracle Instant Client.
The original thin-mode implementation passed 2,462 python-oracledb reference
tests against Oracle 23ai.

Oracle maintains its official driver under the original
[`oracledb` crate name](https://crates.io/crates/oracledb). This project continues
under the `oraclemcp-driver-cx` name.

## TCPS wallets

Set `ConnectOptions::with_wallet_location` to a wallet directory or a standalone
`.p12` file. In a directory, the driver tries `ewallet.pem` first, then
`ewallet.p12` when a wallet password is supplied, then auto-login `cwallet.sso`.
A usable SSO wallet can also supply the identity when the primary wallet cannot
be decrypted. An explicit `.p12` path selects only that file.

Use `with_wallet_password` for PKCS#12 files and encrypted PKCS#8 PEM keys.
Both accept PBES2/PBKDF2 with AES-CBC and legacy PKCS#12 SHA1/3DES. Unsupported
encryption reports the wallet form and algorithm OID. Unencrypted PEM and
auto-login SSO need no wallet password. A wallet error stops the connection
before database authentication.

> ### → [durakovic.ai](https://durakovic.ai)
> I build the hard parts of databases, systems, and AI in production — vendor-neutral,
> cloud or self-hosted. Building something hard on Oracle, Rust, or AI?
> **[hello@durakovic.ai](mailto:hello@durakovic.ai)**

## License

Dual-licensed under [Apache-2.0](LICENSE-APACHE) OR [MIT](LICENSE-MIT) at your option.
