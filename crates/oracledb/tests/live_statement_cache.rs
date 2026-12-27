// Assertion-heavy test code intentionally panics on invariant violations.
#![allow(clippy::unwrap_used)]

//! Live test for configurable statement-cache size (bead 5ah, oraclemcp #10).
//! Exercises the eviction path (tiny cache) and the disabled path (size 0)
//! end to end: many distinct statements must keep working as cursors are evicted
//! and closed via the piggyback queue, and a disabled cache must not retain or
//! reuse anything.
//!
//! Run: PYO_TEST_CONNECT_STRING=localhost:1522/FREEPDB1 PYO_TEST_MAIN_USER=pythontest \
//!      PYO_TEST_MAIN_PASSWORD=pythontest \
//!      cargo test -p oracledb --test live_statement_cache -- --ignored --nocapture
extern crate oraclemcp_driver_cx as oracledb;

use oracledb::protocol::thin::{QueryResult, QueryValue};
use oracledb::protocol::ClientIdentity;
use oracledb::{BlockingConnection, ConnectOptions};

mod common;

fn options() -> ConnectOptions {
    let common::LiveCreds {
        connect_string: cs,
        user,
        password: pw,
    } = common::live_creds_required();
    let id = ClientIdentity::new("stmtcache", "host", "user", "term", "rust").unwrap();
    ConnectOptions::new(cs, user, pw, id)
}

fn execute_raw(
    conn: &mut oracledb::Connection,
    sql: &str,
    prefetch_rows: u32,
) -> oracledb::Result<QueryResult> {
    BlockingConnection::execute_raw(
        conn,
        sql,
        prefetch_rows,
        &[],
        oracledb::protocol::thin::ExecuteOptions::default(),
        None,
    )
}

/// Oracle's beta.4/beta.5 NUMBER bugs can survive a bind/fetch round trip when
/// both ends share the same defect. Compare the server's bytes and equality to
/// a SQL literal, as well as to an independent python-oracledb Decimal bind.
#[test]
#[ignore]
fn upstream_number_bind_bytes_match_python_decimal_and_oracle_literals() {
    use oracledb::protocol::thin::{BindValue, ExecuteOptions};
    let numbers = [
        "0", "0.5", "0.05", "0.005", "0.0005", "0.00005", "0.0123", "0.000123", "1E-4", "1E-130",
        "-0.05", "-0.005", "101", "100", "2500", "-100", "10000", "123.4500", "0.0500", "-2500.00",
    ];
    let reference = std::process::Command::new("python3")
        .args(["-c", r#"
import decimal, os, sys, oracledb
with oracledb.connect(user=os.environ['PYO_TEST_MAIN_USER'],
    password=os.environ['PYO_TEST_MAIN_PASSWORD'],
    dsn=os.environ['PYO_TEST_CONNECT_STRING']) as conn:
    with conn.cursor() as cur:
        for text in sys.argv[1:]:
            sql = f"SELECT DUMP(:1,16), DUMP({text},16), CASE WHEN :2={text} THEN 1 ELSE 0 END, TO_CHAR(:3,'TM9','NLS_NUMERIC_CHARACTERS=''.,''') FROM SYS.DUAL"
            value = decimal.Decimal(text)
            row = cur.execute(sql, [value, value, value]).fetchone()
            assert row[0] == row[1] and row[2] == 1, (text, row)
            print(text, *row, sep='\t')
"#])
        .args(numbers)
        .output().expect("python-oracledb reference must be installed");
    assert!(
        reference.status.success(),
        "python reference: {}",
        String::from_utf8_lossy(&reference.stderr)
    );
    let output = String::from_utf8(reference.stdout).unwrap();
    let rows: Vec<_> = output.lines().collect();
    assert_eq!(rows.len(), numbers.len());
    let mut conn = BlockingConnection::connect(options()).unwrap();
    for (number, reference) in numbers.into_iter().zip(rows) {
        let expected: Vec<_> = reference.split('\t').collect();
        assert_eq!(expected.len(), 5);
        assert_eq!(expected[0], number);
        let sql = format!(
            "SELECT DUMP(:1,16), DUMP({number},16), \
            CASE WHEN :2={number} THEN 1 ELSE 0 END, \
            TO_CHAR(:3,'TM9','NLS_NUMERIC_CHARACTERS=''.,''') FROM SYS.DUAL"
        );
        let result = BlockingConnection::execute_raw(
            &mut conn,
            &sql,
            2,
            &[vec![BindValue::Number(number.into()); 3]],
            ExecuteOptions::default(),
            Some(3000),
        )
        .unwrap_or_else(|err| panic!("NUMBER {number}: {err}"));
        assert_eq!(result.rows.len(), 1);
        for col in [0, 1, 3] {
            assert_eq!(
                result.cell(0, col).and_then(QueryValue::as_text),
                Some(expected[col + 1]),
                "NUMBER {number}, column {col}"
            );
        }
        assert_eq!(
            result.cell(0, 2).and_then(QueryValue::as_i64),
            Some(1),
            "NUMBER {number}"
        );
    }
    BlockingConnection::close(conn).unwrap();
}

#[test]
#[ignore]
fn upstream_repeated_and_null_columns_survive_prefetch_and_fetch_boundaries() {
    let mut conn = BlockingConnection::connect(options()).unwrap();
    for prefetch in [2, 3, 8, 50] {
        let mut batch = execute_raw(
            &mut conn,
            "SELECT 'repeat', CAST(NULL AS VARCHAR2(20)), level \
             FROM SYS.DUAL CONNECT BY level <= 43 ORDER BY level",
            prefetch,
        )
        .unwrap();
        assert_eq!(batch.rows.len(), usize::min(prefetch as usize, 43));
        let mut seen = 0;
        loop {
            for row in &batch.rows {
                seen += 1;
                assert_eq!(
                    row[0].as_ref().and_then(QueryValue::as_text),
                    Some("repeat")
                );
                assert_eq!(row[1], None);
                assert_eq!(row[2].as_ref().and_then(QueryValue::as_i64), Some(seen));
            }
            if !batch.more_rows {
                break;
            }
            assert!(!batch.rows.is_empty(), "fetch must make progress");
            batch = BlockingConnection::fetch_rows(
                &mut conn,
                batch.cursor_id,
                7,
                batch.rows.last().map(Vec::as_slice),
            )
            .unwrap();
        }
        assert_eq!(seen, 43, "prefetch {prefetch}");
    }
    BlockingConnection::close(conn).unwrap();
}

fn fixture_name(suffix: &str) -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    format!(
        "VOP_{suffix}_{:X}_{:X}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros()
    )
}

#[test]
#[ignore]
fn upstream_description_failover_authenticates_to_the_selected_service() {
    let creds = common::live_creds_required();
    let endpoint = oracledb::protocol::net::EasyConnect::parse(&creds.connect_string).unwrap();
    assert_eq!(endpoint.protocol, oracledb::protocol::net::Protocol::Tcp);
    let unavailable = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = unavailable.local_addr().unwrap().port();
    drop(unavailable);
    let dsn = format!(
        "(DESCRIPTION_LIST=(LOAD_BALANCE=OFF)\
        (DESCRIPTION=(CONNECT_TIMEOUT=3)(SDU=4096)\
        (ADDRESS=(PROTOCOL=tcp)(HOST=127.0.0.1)(PORT={port}))\
        (CONNECT_DATA=(SERVICE_NAME=VOP_NOT_A_SERVICE)))\
        (DESCRIPTION=(SDU=16384)\
        (ADDRESS=(PROTOCOL=tcp)(HOST={})(PORT={}))\
        (CONNECT_DATA=(SERVICE_NAME={}))))",
        endpoint.host, endpoint.port, endpoint.service_name
    );
    let identity = ClientIdentity::new("vop-failover", "host", "user", "term", "rust").unwrap();
    let mut conn = BlockingConnection::connect(ConnectOptions::new(
        dsn,
        creds.user,
        creds.password,
        identity,
    ))
    .unwrap();
    let value: i64 = BlockingConnection::query_one(&mut conn, "SELECT 42 FROM SYS.DUAL", ())
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(value, 42);
    BlockingConnection::close(conn).unwrap();
}

#[test]
#[ignore]
fn upstream_failed_parse_is_reparsed_after_the_missing_object_is_created() {
    let mut conn = BlockingConnection::connect(options()).unwrap();
    let table = fixture_name("PARSE");
    let sql = format!("SELECT n FROM {table}");
    let err = execute_raw(&mut conn, &sql, 2).unwrap_err();
    assert_eq!(err.ora_code(), Some(942));
    BlockingConnection::execute(&mut conn, &format!("CREATE TABLE {table} (n NUMBER)"), ())
        .unwrap();
    BlockingConnection::execute(&mut conn, &format!("INSERT INTO {table} VALUES (42)"), ())
        .unwrap();
    let result = execute_raw(&mut conn, &sql, 2).unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.cell(0, 0).and_then(QueryValue::as_i64), Some(42));
    BlockingConnection::rollback(&mut conn).unwrap();
    BlockingConnection::execute(&mut conn, &format!("DROP TABLE {table} PURGE"), ()).unwrap();
    BlockingConnection::close(conn).unwrap();
}

#[test]
#[ignore]
fn upstream_leading_line_comments_preserve_query_dml_and_plsql_execution() {
    let mut conn = BlockingConnection::connect(options()).unwrap();
    let table = fixture_name("COMMENT");
    BlockingConnection::execute(&mut conn, &format!("CREATE TABLE {table} (n NUMBER)"), ())
        .unwrap();
    for prefix in [
        "-- c\n",
        "--c\n",
        "\n-- c\n",
        "-- one\r\n-- two\n",
        "/* block */\n--line\n",
    ] {
        let result =
            execute_raw(&mut conn, &format!("{prefix}SELECT 42 FROM SYS.DUAL"), 2).unwrap();
        assert_eq!(result.cell(0, 0).and_then(QueryValue::as_i64), Some(42));
        BlockingConnection::execute(
            &mut conn,
            &format!("{prefix}INSERT INTO {table} VALUES (1)"),
            (),
        )
        .unwrap();
        BlockingConnection::execute(
            &mut conn,
            &format!("{prefix}BEGIN INSERT INTO {table} VALUES (2); END;"),
            (),
        )
        .unwrap();
    }
    let count: i64 =
        BlockingConnection::query_one(&mut conn, &format!("SELECT COUNT(*) FROM {table}"), ())
            .unwrap()
            .get(0)
            .unwrap();
    assert_eq!(count, 10);
    BlockingConnection::rollback(&mut conn).unwrap();
    BlockingConnection::execute(&mut conn, &format!("DROP TABLE {table} PURGE"), ()).unwrap();
    BlockingConnection::close(conn).unwrap();
}

#[test]
#[ignore]
fn upstream_returning_trigger_error_returns_oracle_error_and_keeps_session_usable() {
    use oracledb::protocol::thin::{BindValue, ExecuteOptions, ORA_TYPE_NUM_NUMBER};
    let mut conn = BlockingConnection::connect(options()).unwrap();
    let table = fixture_name("RETURN");
    let trigger = fixture_name("TRIGGER");
    BlockingConnection::execute(&mut conn, &format!("CREATE TABLE {table} (n NUMBER)"), ())
        .unwrap();
    BlockingConnection::execute(
        &mut conn,
        &format!(
            "CREATE TRIGGER {trigger} BEFORE INSERT ON {table} \
        BEGIN RAISE_APPLICATION_ERROR(-20001, 'VOP returning regression'); END;"
        ),
        (),
    )
    .unwrap();
    let sql = format!("INSERT INTO {table} VALUES (42) RETURNING n INTO :1");
    let binds = [vec![BindValue::ReturnOutput {
        ora_type_num: ORA_TYPE_NUM_NUMBER,
        csfrm: 0,
        buffer_size: 22,
    }]];
    let err = BlockingConnection::execute_raw(
        &mut conn,
        &sql,
        0,
        &binds,
        ExecuteOptions::default(),
        Some(3000),
    )
    .unwrap_err();
    // A client timeout would bound a hang but would not prove the server error
    // was decoded or that the response boundary was drained.
    assert_eq!(err.ora_code(), Some(20001), "{err}");
    assert!(!conn.is_dead());
    let count: i64 =
        BlockingConnection::query_one(&mut conn, &format!("SELECT COUNT(*) FROM {table}"), ())
            .unwrap()
            .get(0)
            .unwrap();
    assert_eq!(count, 0);
    BlockingConnection::execute(&mut conn, &format!("ALTER TRIGGER {trigger} DISABLE"), ())
        .unwrap();
    let result = BlockingConnection::execute_raw(
        &mut conn,
        &sql,
        0,
        &binds,
        ExecuteOptions::default(),
        Some(3000),
    )
    .unwrap();
    assert_eq!(result.row_count, 1);
    assert_eq!(result.return_values.len(), 1);
    assert_eq!(result.return_values[0].0, 0);
    assert_eq!(result.return_values[0].1.len(), 1);
    assert_eq!(
        result.return_values[0].1[0]
            .as_ref()
            .and_then(QueryValue::as_i64),
        Some(42)
    );
    BlockingConnection::rollback(&mut conn).unwrap();
    BlockingConnection::execute(&mut conn, &format!("DROP TABLE {table} PURGE"), ()).unwrap();
    BlockingConnection::close(conn).unwrap();
}

fn run_n_distinct(conn: &mut oracledb::Connection, n: i64) {
    for i in 1..=n {
        // Each statement is distinct SQL text, so each takes a cache slot.
        let sql = format!("select {i} + level from dual connect by level <= 2");
        let r = execute_raw(conn, &sql, 10).unwrap();
        let first = r.cell(0, 0).and_then(QueryValue::as_i64).unwrap();
        assert_eq!(first, i + 1, "row 0 of stmt {i}");
        assert_eq!(r.rows.len(), 2);
    }
}

#[test]
#[ignore]
fn tiny_cache_evicts_and_keeps_working() {
    // Cache of 3, but 30 distinct statements -> heavy eviction + cursor close
    // piggybacking. Every statement must still execute correctly.
    let mut c = BlockingConnection::connect(options().with_statement_cache_size(3)).unwrap();
    run_n_distinct(&mut c, 30);
    // Re-run an earlier statement (long evicted) — must re-prepare cleanly.
    let r = execute_raw(
        &mut c,
        "select 1 + level from dual connect by level <= 2",
        10,
    )
    .unwrap();
    assert_eq!(r.cell(0, 0).and_then(QueryValue::as_i64), Some(2));
    BlockingConnection::close(c).ok();
}

#[test]
#[ignore]
fn disabled_cache_size_zero_keeps_working() {
    // Caching disabled: each statement's cursor is closed after use, never
    // retained. Repeated execution of the same SQL must still work.
    let mut c = BlockingConnection::connect(options().with_statement_cache_size(0)).unwrap();
    for _ in 0..10 {
        let r = execute_raw(&mut c, "select 42 from dual", 1).unwrap();
        assert_eq!(r.cell(0, 0).and_then(QueryValue::as_i64), Some(42));
    }
    run_n_distinct(&mut c, 10);
    BlockingConnection::close(c).ok();
}

/// With caching disabled (size 0) the executed cursor is queued for close, yet a
/// query whose result spans multiple fetch batches must still drain correctly:
/// the close-cursors piggyback only rides the next *execute*, never a `fetch`, so
/// the still-open cursor survives until the caller is done with it. (Guards the
/// size-0 disable path against closing an in-use cursor mid-fetch.)
#[test]
#[ignore]
fn disabled_cache_multibatch_fetch_survives() {
    let mut c = BlockingConnection::connect(options().with_statement_cache_size(0)).unwrap();
    // prefetch 5 over 100 rows -> first batch leaves more_rows set, cursor open.
    let first = execute_raw(&mut c, "select level from dual connect by level <= 100", 5).unwrap();
    assert!(
        first.more_rows,
        "expected an unfinished cursor for the test"
    );
    assert_ne!(first.cursor_id, 0);
    let prev = first.rows.last().cloned();
    let rest =
        BlockingConnection::fetch_rows(&mut c, first.cursor_id, 100, prev.as_deref()).unwrap();
    assert_eq!(
        first.rows.len() + rest.rows.len(),
        100,
        "all rows fetched despite size-0 caching"
    );
    BlockingConnection::close(c).ok();
}

/// Regression for bead rust-oracledb-ilel: re-executing a CACHED statement with
/// a bind of a DIFFERENT type must re-describe the statement instead of letting
/// the server coerce through the stale cached bind metadata (ORA-01722 when a
/// text bind hits a cursor parsed with a NUMBER bind). The reference driver
/// tracks the bound metadata per statement and falls back to a full re-parse
/// when the shape changes (thin/statement.pyx `_set_var` -> `_binds_changed`).
/// One SQL text, NUMBER -> TEXT -> RAW -> NUMBER, all on the same connection.
#[test]
#[ignore]
fn rebind_type_change_on_cached_statement_redescribes() {
    let mut c = BlockingConnection::connect(options()).unwrap();
    let sql = "select :1 from dual";
    // 1) NUMBER: parses the statement and caches its cursor with NUMBER
    //    bind metadata.
    let n: i64 = BlockingConnection::query_one(&mut c, sql, (42i64,))
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(n, 42);
    // 2) TEXT on the SAME cached SQL: without re-describe the server converts
    //    the text through the stale NUMBER bind metadata -> ORA-01722.
    let unicode = "naïve-Ω-δοκιμή-支持-🎯";
    let t: String = BlockingConnection::query_one(&mut c, sql, (unicode,))
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(t, unicode);
    // 3) RAW: a third distinct bind type on the same cached statement.
    let raw_in: Vec<u8> = vec![0xde, 0xad, 0xbe, 0xef, 0x00, 0x7f];
    let raw_out: Vec<u8> = BlockingConnection::query_one(&mut c, sql, (raw_in.clone(),))
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(raw_out, raw_in);
    // 4) Back to NUMBER: the cache entry must still be usable after the
    //    type churn.
    let n2: i64 = BlockingConnection::query_one(&mut c, sql, (7i64,))
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(n2, 7);
    BlockingConnection::close(c).ok();
}

/// Requires an administrator in PYO_TEST_MAIN_USER. The observed application
/// user receives only CREATE SESSION; its cursor count is read by the separate
/// administrator so sampling cannot change the application session's cursors.
#[test]
#[ignore]
fn failed_parses_retire_returned_cursors_on_the_same_session(
) -> Result<(), Box<dyn std::error::Error>> {
    use std::time::{SystemTime, UNIX_EPOCH};

    fn cycle(c: &mut oracledb::Connection, index: usize) -> Result<(), Box<dyn std::error::Error>> {
        // Eight SQL texts exceed the two-entry cache and force close piggybacks.
        let value = (index % 8) as i64;
        let actual: i64 =
            BlockingConnection::query_one(c, &format!("select {value} from SYS.DUAL"), ())?
                .get(0)?;
        if actual != value {
            return Err(format!("successful query returned {actual}, expected {value}").into());
        }
        let missing = BlockingConnection::query_one(c, "select * from QXP_MISSING_TABLE", ())
            .err()
            .ok_or("missing-table parse unexpectedly succeeded")?;
        let denied = BlockingConnection::execute(c, "create table QXP_DENIED_TABLE (n number)", ())
            .err()
            .ok_or("CREATE TABLE unexpectedly succeeded for CREATE SESSION-only user")?;
        if missing.ora_code() != Some(942) || denied.ora_code() != Some(1031) {
            return Err(format!("expected ORA-00942/01031, got {missing}; {denied}").into());
        }
        Ok(())
    }

    fn opened_cursors(
        admin: &mut oracledb::Connection,
        sid: u32,
        serial: u16,
        user: &str,
    ) -> oracledb::Result<i64> {
        BlockingConnection::query_one(
            admin,
            "select st.value from SYS.V_$SESSTAT st \
             join SYS.V_$STATNAME n on n.statistic# = st.statistic# \
             join SYS.V_$SESSION s on s.sid = st.sid \
             where s.sid = :1 and s.serial# = :2 and s.username = :3 \
             and n.name = 'opened cursors current'",
            (i64::from(sid), i64::from(serial), user),
        )?
        .get(0)
    }

    let creds = common::live_creds_required();
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
    let user = format!("QXP{:X}{nonce:X}", std::process::id());
    let password = format!("Qxp9_{nonce:X}");
    let mut admin = BlockingConnection::connect(options())?;
    BlockingConnection::execute(
        &mut admin,
        &format!("create user {user} identified by \"{password}\""),
        (),
    )?;
    let result = (|| -> Result<_, Box<dyn std::error::Error>> {
        BlockingConnection::execute(&mut admin, &format!("grant create session to {user}"), ())?;
        let mut observations = Vec::new();
        for cache_size in [0, 2] {
            let identity =
                ClientIdentity::new("failed-parse-custody", "host", "user", "term", "rust")?;
            let mut app = BlockingConnection::connect(
                ConnectOptions::new(&creds.connect_string, &user, &password, identity)
                    .with_statement_cache_size(cache_size),
            )?;
            let sid = app.session_id();
            let serial = app.serial_num();
            let measured = (|| -> Result<_, Box<dyn std::error::Error>> {
                // Warm two complete SQL-text cycles. Each sample is taken at
                // the identical boundary: the final failed cursor awaits its
                // next execute's close piggyback. No tolerance is added.
                for index in 0..16 {
                    cycle(&mut app, index)?;
                }
                let baseline = opened_cursors(&mut admin, sid, serial, &user)?;
                let mut peak = baseline;
                for index in 16..80 {
                    cycle(&mut app, index)?;
                    peak = peak.max(opened_cursors(&mut admin, sid, serial, &user)?);
                }
                if (app.session_id(), app.serial_num()) != (sid, serial) {
                    return Err("application session changed during failed parses".into());
                }
                Ok((cache_size, sid, serial, baseline, peak))
            })();
            let closed = BlockingConnection::close(app);
            observations.push(measured?);
            closed?;
        }
        Ok(observations)
    })();
    // Always remove the owned disposable user, including on a driver error.
    let dropped = BlockingConnection::execute(&mut admin, &format!("drop user {user} cascade"), ());
    let closed = BlockingConnection::close(admin);
    dropped?;
    closed?;
    let observations = result?;
    for (cache_size, sid, serial, baseline, peak) in &observations {
        eprintln!("cache={cache_size} sid={sid} serial={serial} opened cursors current: baseline={baseline}, peak={peak}");
    }
    for (cache_size, _, _, baseline, peak) in observations {
        assert!(peak <= baseline, "failed parses leaked cursors with cache={cache_size}: baseline={baseline}, peak={peak}");
    }
    Ok(())
}

const NINE_ROWS: &str = "select 1000 + level from dual connect by level <= 9";

fn numbers(result: &QueryResult) -> Vec<i64> {
    let number = |row: &Vec<Option<QueryValue>>| row[0].as_ref().and_then(QueryValue::as_i64);
    result.rows.iter().filter_map(number).collect()
}

fn the_rest(conn: &mut oracledb::Connection, first: &QueryResult) -> Vec<i64> {
    let mut all = numbers(first);
    let mut last = first.rows.last().cloned();
    let mut more_rows = first.more_rows;
    while more_rows {
        let page = BlockingConnection::fetch_rows_with_columns(
            conn,
            first.cursor_id,
            3,
            &first.columns,
            last.as_deref(),
        )
        .expect("next page");
        all.extend(numbers(&page));
        last = page.rows.last().cloned().or(last);
        more_rows = page.more_rows;
    }
    all
}

/// The server gives the number of a closed cursor to the next statement. After
/// an error on a later page the caller still has the number, and with it used to
/// read (and take away) the rows of that other statement.
#[test]
#[ignore]
fn a_failed_cursor_never_reads_another_statements_rows() {
    use oracledb::protocol::thin::{ExecuteOptions, TNS_FETCH_ORIENTATION_CURRENT};
    // The fifth row fails, which is on the third page.
    const FAILS: &str = "select level, 1 / (5 - level) from dual connect by level <= 9";
    let mut conn = BlockingConnection::connect(options()).unwrap();
    let conn = &mut conn;
    for release in [true, false] {
        let first = execute_raw(conn, FAILS, 2).unwrap();
        let (id, columns) = (first.cursor_id, &first.columns);
        let mut last = first.rows.last().cloned();
        let error = loop {
            let last_row = last.as_deref();
            match BlockingConnection::fetch_rows_with_columns(conn, id, 2, columns, last_row) {
                Ok(page) => last = page.rows.last().cloned(),
                Err(error) => break error,
            }
        };
        assert_eq!(error.ora_code(), Some(1476), "{error}");

        let other = execute_raw(conn, NINE_ROWS, 2).unwrap();
        assert_ne!(other.cursor_id, id);
        let position = TNS_FETCH_ORIENTATION_CURRENT;
        let again = ExecuteOptions::default().with_cursor_id(id);
        for outcome in [
            BlockingConnection::fetch_rows(conn, id, 2, None),
            BlockingConnection::fetch_rows_with_columns(conn, id, 2, columns, None),
            BlockingConnection::define_and_fetch_rows_with_columns(conn, id, 2, columns, None),
            BlockingConnection::scroll_cursor(conn, FAILS, id, 2, position, 1),
            BlockingConnection::execute_raw(conn, FAILS, 2, &[], again, None),
        ] {
            assert!(
                matches!(outcome, Err(oracledb::Error::CursorFailed(failed)) if failed == id),
                "{outcome:?}"
            );
        }
        assert_eq!(the_rest(conn, &other), (1001..=1009).collect::<Vec<_>>());
        conn.release_cursor(other.cursor_id);
        if release {
            conn.release_cursor(id);
        } else {
            conn.close_cursor(id);
        }
    }
}

/// A cursor somebody still fetches from stays open when its statement leaves the
/// cache, is not cached at all, or runs a second time.
#[test]
#[ignore]
fn a_cursor_in_use_is_not_closed_or_shared() {
    use oracledb::protocol::thin::ExecuteOptions;
    let all: Vec<i64> = (1001..=1009).collect();
    let uncached = ExecuteOptions::default().with_cache_statement(false);
    for cache_size in [0, 2] {
        let options = options().with_statement_cache_size(cache_size);
        let conn = &mut BlockingConnection::connect(options).unwrap();
        let first = execute_raw(conn, NINE_ROWS, 2).unwrap();
        let second =
            BlockingConnection::execute_raw(conn, NINE_ROWS, 2, &[], uncached, None).unwrap();
        let mut open = Vec::new();
        for index in 0..5 {
            let sql = format!("select {index} + level from dual connect by level <= 9");
            open.push(execute_raw(conn, &sql, 2).unwrap());
        }
        assert_eq!(the_rest(conn, &first), all, "cache size {cache_size}");
        assert_eq!(the_rest(conn, &second), all, "cache size {cache_size}");
        for (index, result) in (0..).zip(&open) {
            let expected: Vec<i64> = (index + 1..=index + 9).collect();
            assert_eq!(the_rest(conn, result), expected);
        }
    }
}

/// Every cursor that is handed back gets closed or reused. The server allows 300
/// open ones unless OPEN_CURSORS was changed.
#[test]
#[ignore]
fn returned_cursors_do_not_pile_up() {
    use oracledb::protocol::thin::ExecuteOptions;
    const ROUNDS: usize = 400;
    let conn = &mut BlockingConnection::connect(options()).unwrap();
    let uncached = ExecuteOptions::default().with_cache_statement(false);
    let parse_only = ExecuteOptions::default().with_parse_only(true);
    for round in 0..ROUNDS {
        for (sql, options) in [
            ("select 1 from dual", uncached),
            ("begin null; end;", uncached),
            ("select 2 from dual", parse_only),
        ] {
            let result = BlockingConnection::execute_raw(conn, sql, 2, &[], options, None)
                .unwrap_or_else(|err| panic!("{sql}, round {round}: {err}"));
            conn.release_cursor(result.cursor_id);
        }
        let sql = format!("select 1 / (4 - level), {round} from dual connect by level <= 9");
        let failing = execute_raw(conn, &sql, 2)
            .unwrap_or_else(|err| panic!("failing page, round {round}: {err}"));
        let last = failing.rows.last().map(Vec::as_slice);
        BlockingConnection::fetch_rows(conn, failing.cursor_id, 5, last).unwrap_err();
        conn.release_cursor(failing.cursor_id);

        // These keep the cursor to themselves.
        BlockingConnection::execute(conn, "select 3 from dual", ())
            .unwrap_or_else(|err| panic!("execute, round {round}: {err}"));
        let described = BlockingConnection::describe_object_type(conn, "SYS", "NO_SUCH");
        assert!(described.unwrap_err().ora_code().is_none(), "round {round}");
    }

    #[cfg(feature = "arrow")]
    for round in 0..ROUNDS {
        let arrow = oracledb::arrow::ArrowFetchOptions::default();
        for abandoned in [true, false] {
            let mut fetch = BlockingConnection::fetch_record_batches(conn, NINE_ROWS, 4, &arrow)
                .unwrap_or_else(|err| panic!("batches, round {round}: {err}"));
            let mut rows = 0;
            while let Some(batch) = BlockingConnection::next_record_batch(conn, &mut fetch).unwrap()
            {
                rows += batch.num_rows();
                if abandoned {
                    fetch.close(conn);
                }
            }
            assert_eq!(rows, if abandoned { 4 } else { 9 });
        }
        // Dropped without a word, before and after the first batch.
        for fetched in [false, true] {
            let mut fetch = BlockingConnection::fetch_record_batches(conn, NINE_ROWS, 4, &arrow)
                .unwrap_or_else(|err| panic!("dropped batches, round {round}: {err}"));
            if fetched {
                BlockingConnection::next_record_batch(conn, &mut fetch).unwrap();
            }
        }
    }
}

/// The cursors of pipeline operations, handed back like any other.
#[test]
#[ignore]
fn pipeline_cursors_do_not_pile_up() {
    use oracledb::PipelineRequest;
    let conn = &mut BlockingConnection::connect(options()).unwrap();
    if !conn.supports_pipelining() {
        eprintln!("SKIP: pipelining needs 23ai");
        return;
    }
    let operation = |sql: &str| PipelineRequest::execute(sql, Vec::new(), 2);
    let requests = [operation(NINE_ROWS), operation("begin null; end;")];
    for round in 0..400 {
        for result in BlockingConnection::run_pipeline_decoded(conn, &requests, true).unwrap() {
            let result = result.unwrap_or_else(|err| panic!("round {round}: {err}"));
            if round == 0 && !result.columns.is_empty() {
                assert_eq!(the_rest(conn, &result), (1001..=1009).collect::<Vec<_>>());
            }
            conn.release_cursor(result.cursor_id);
        }
    }
}

/// After a call timeout the session stays usable, so it must not lose a cursor
/// each time. The server allows 300 open ones.
#[test]
#[ignore]
fn timed_out_executes_do_not_pile_up() {
    use oracledb::protocol::thin::{BindValue, ExecuteOptions, ORA_TYPE_NUM_VARCHAR};
    let conn = &mut BlockingConnection::connect(options()).unwrap();
    let out = BindValue::Output {
        ora_type_num: ORA_TYPE_NUM_VARCHAR,
        csfrm: 1,
        buffer_size: 10,
    };
    let slow_query = "select count(*) from all_objects a, all_objects b, all_objects c \
                      where a.object_id + b.object_id + c.object_id = -1";
    let uncached = ExecuteOptions::default().with_cache_statement(false);
    for round in 0..105 {
        for (sql, binds, options) in [
            ("begin loop null; end loop; end;", vec![], uncached),
            // Sleeping cannot be interrupted: this call ends by itself, and its
            // response arrives after the timeout.
            (
                "begin :1 := 'x'; dbms_session.sleep(0.05); end;",
                vec![vec![out.clone()]],
                ExecuteOptions::default(),
            ),
            (slow_query, vec![], ExecuteOptions::default()),
        ] {
            let result = BlockingConnection::execute_raw(conn, sql, 2, &binds, options, Some(20));
            assert!(
                matches!(result, Err(oracledb::Error::CallTimeout(20))),
                "round {round}: {result:?}"
            );
        }
    }
    let result = execute_raw(conn, NINE_ROWS, 20).unwrap();
    assert_eq!(numbers(&result), (1001..=1009).collect::<Vec<_>>());
}

/// A nested cursor fails and closes with its parent. Its number then belongs to
/// a new nested cursor, on a later page of another statement.
#[test]
#[ignore]
fn a_nested_cursor_with_a_used_number_is_readable() {
    const NESTED: &str = "select level n, cursor(select 100 + level from dual \
                          connect by level <= 3) c from dual connect by level <= 4";
    const FAILS: &str = "select cursor(select 1 / (3 - level) from dual \
                         connect by level <= 9) c from dual";
    fn nested(rows: &[Vec<Option<QueryValue>>]) -> Vec<oracledb::protocol::thin::CursorValue> {
        let cursor = |value: &QueryValue| match value {
            QueryValue::Cursor(cursor) => Some((**cursor).clone()),
            _ => None,
        };
        rows.iter().flatten().flatten().filter_map(cursor).collect()
    }
    for page in ["fetch", "define", "borrowed", "overlapping"] {
        let conn = &mut BlockingConnection::connect(options()).unwrap();
        let first = execute_raw(conn, "select 7 from dual", 2).unwrap();
        conn.release_cursor(first.cursor_id);
        let good = execute_raw(conn, NESTED, 1).unwrap();
        let parent = execute_raw(conn, FAILS, 2).unwrap();
        let failed = nested(&parent.rows).remove(0);
        BlockingConnection::fetch_cursor(conn, &failed, 50).unwrap_err();
        conn.close_cursor(parent.cursor_id);
        // Carries the close and takes no new number.
        let first = execute_raw(conn, "select 7 from dual", 2).unwrap();
        conn.release_cursor(first.cursor_id);

        let last = good.rows.last().map(Vec::as_slice);
        let (id, columns) = (good.cursor_id, &good.columns);
        let borrowed = |batch: &oracledb::protocol::thin::BorrowedRowBatch| {
            let mut rows = Vec::new();
            batch
                .for_each_row_ref(|row| {
                    let owned = row
                        .iter()
                        .map(|cell| cell.as_ref().map(|v| v.to_owned_value()));
                    rows.push(owned.collect::<Vec<_>>());
                    Ok::<(), oracledb::protocol::ProtocolError>(())
                })
                .unwrap();
            rows
        };
        let rows = match page {
            "fetch" => {
                BlockingConnection::fetch_rows_with_columns(conn, id, 10, columns, last)
                    .unwrap()
                    .rows
            }
            "define" => {
                BlockingConnection::define_and_fetch_rows_with_columns(conn, id, 10, columns, last)
                    .unwrap()
                    .rows
            }
            _ => {
                use asupersync::runtime::{reactor, RuntimeBuilder};
                let runtime = RuntimeBuilder::current_thread()
                    .with_reactor(reactor::create_reactor().unwrap())
                    .build()
                    .unwrap();
                let result = runtime.block_on(async {
                    let cx = &asupersync::Cx::current().unwrap();
                    if page == "borrowed" {
                        conn.fetch_rows_ref(cx, id, 10, last).await
                    } else {
                        conn.fetch_rows_request(cx, id, 10).await?;
                        conn.fetch_rows_ref_response(cx, id, last).await
                    }
                });
                borrowed(&result.unwrap().batch)
            }
        };
        let cursors = nested(&rows);
        let numbers_again: Vec<u32> = cursors.iter().map(|cursor| cursor.cursor_id).collect();
        assert!(
            numbers_again.contains(&failed.cursor_id),
            "{page}: the server did not reuse {}: {numbers_again:?}",
            failed.cursor_id
        );
        for cursor in &cursors {
            let rows = BlockingConnection::fetch_cursor(conn, cursor, 10).unwrap();
            assert_eq!(numbers(&rows), [101, 102, 103], "{page}");
        }
    }
}

/// A value the driver cannot or does not want to decode used to make the call
/// wait forever before 23ai. The timeouts bound that.
#[test]
#[ignore]
fn short_row_ids_and_values_that_do_not_fit_end_the_call() {
    use oracledb::protocol::thin::{BindValue, ExecuteOptions, ORA_TYPE_NUM_VARCHAR};
    const TIMEOUT: Option<u32> = Some(5000);
    let conn = &mut BlockingConnection::connect(options()).unwrap();
    let table = fixture_name("IOT");
    let statement = |conn: &mut oracledb::Connection, sql: &str| {
        BlockingConnection::execute(conn, sql, ()).unwrap_or_else(|err| panic!("{sql}: {err}"));
    };
    statement(
        conn,
        &format!(
            "CREATE TABLE {table} (k VARCHAR2(40) PRIMARY KEY, v VARCHAR2(40)) \
             ORGANIZATION INDEX"
        ),
    );
    let keys = ["a", "bc", "a key long enough for a long row ID"];
    for key in keys {
        statement(conn, &format!("INSERT INTO {table} VALUES ('{key}', 'v')"));
    }
    BlockingConnection::commit(conn).unwrap();

    let run = |conn: &mut oracledb::Connection, sql: &str, binds: Vec<BindValue>| {
        let options = ExecuteOptions::default();
        BlockingConnection::execute_raw(conn, sql, 10, &[binds], options, TIMEOUT)
    };
    let text = |result: &QueryResult, row, column| {
        let value = result.cell(row, column).and_then(QueryValue::as_text);
        value.map(str::to_string)
    };
    // The server's own text for the row ID, and the way back with a bind.
    let sql = format!("SELECT rowid, CAST(rowid AS VARCHAR2(200)), k FROM {table} ORDER BY k");
    let result =
        BlockingConnection::execute_raw(conn, &sql, 10, &[], ExecuteOptions::default(), TIMEOUT);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let result = result.expect("row IDs");
        assert_eq!(result.rows.len(), keys.len());
        let mut sorted = keys;
        sorted.sort_unstable();
        for (row, key) in sorted.into_iter().enumerate() {
            let Some(QueryValue::Rowid(row_id)) = result.cell(row, 0) else {
                panic!("no row ID: {:?}", result.rows[row]);
            };
            assert_eq!(Some(row_id.clone()), text(&result, row, 1), "{key}");
            let by_row_id = format!("SELECT k FROM {table} WHERE rowid = :1");
            let found = run(conn, &by_row_id, vec![BindValue::Text(row_id.clone())]).unwrap();
            assert_eq!(text(&found, 0, 0).as_deref(), Some(key));
        }

        // The update is done although its value does not fit.
        let update = format!("UPDATE {table} SET v = 'longer' WHERE k = 'a' RETURNING v INTO :1");
        let small = BindValue::ReturnOutput {
            ora_type_num: ORA_TYPE_NUM_VARCHAR,
            csfrm: 1,
            buffer_size: 3,
        };
        assert!(!conn.transaction_in_progress());
        let error = run(conn, &update, vec![small]).unwrap_err();
        assert!(
            error.to_string().contains("truncated DML RETURNING"),
            "{error}"
        );
        assert!(conn.transaction_in_progress());
        assert!(!conn.is_dead());
        let value = format!("SELECT v FROM {table} WHERE k = :1");
        let key = || vec![BindValue::Text("a".into())];
        assert_eq!(
            text(&run(conn, &value, key()).unwrap(), 0, 0).as_deref(),
            Some("longer")
        );
        BlockingConnection::rollback(conn).unwrap();
        assert!(!conn.transaction_in_progress());
        assert_eq!(
            text(&run(conn, &value, key()).unwrap(), 0, 0).as_deref(),
            Some("v")
        );
    }));
    let conn = &mut BlockingConnection::connect(options()).unwrap();
    statement(conn, &format!("DROP TABLE {table} PURGE"));
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
