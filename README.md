# oraclemcp-driver-cx

An Oracle Database driver written entirely in Rust. It talks to the database
directly, so you do not need Oracle Instant Client or any C library.

It is the driver of the [oraclemcp](https://github.com/MuhDur/oraclemcp) server and
can be used on its own. It is async and built on
[asupersync](https://crates.io/crates/asupersync). Ordinary programs can use the
blocking interface shown below.

> _An independent project, not affiliated with Oracle._ Oracle's own Rust driver is
> the [`oracledb`](https://crates.io/crates/oracledb) crate. This project used that
> name until version 0.9.1.

## Start

```sh
cargo add oraclemcp-driver-cx
```

```rust
use oraclemcp_driver_cx::protocol::ClientIdentity;
use oraclemcp_driver_cx::{BlockingConnection, ConnectOptions, FromRow};

#[derive(FromRow)]
struct Emp {
    id: i64,
    name: String,
    manager_id: Option<i64>, // the column can be NULL
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // What the database shows about this session:
    // program, machine, operating system user, terminal, driver
    let identity = ClientIdentity::new("billing", "host1", "app", "term1", "driver-cx")?;
    let password = std::env::var("DB_PASSWORD")?;
    let options = ConnectOptions::new("dbhost:1521/FREEPDB1", "app_user", password, identity);

    let mut conn = BlockingConnection::connect(options)?;
    let emps: Vec<Emp> = BlockingConnection::query(
        &mut conn,
        "select id, name, manager_id from emp where dept = :1",
        (40,),
    )?
    .into_typed()?;
    for e in &emps {
        println!("{}: {} (manager {:?})", e.id, e.name, e.manager_id);
    }
    BlockingConnection::close(conn)?;
    Ok(())
}
```

It builds with stable Rust on Linux and macOS. On x86-64, set the compiler flag
`--cfg curve25519_dalek_backend="serial"` in your project. One dependency
(`curve25519-dalek` 4.1.3) can calculate wrongly without it
([RUSTSEC-2026-0620](https://rustsec.org/advisories/RUSTSEC-2026-0620.html)). For
example in `.cargo/config.toml`:

```toml
[build]
rustflags = ["--cfg", "curve25519_dalek_backend=\"serial\""]
```

Features, connect tracing and more are described on
[crates.io](https://crates.io/crates/oraclemcp-driver-cx). What changed is in the
[changelog](CHANGELOG.md).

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
