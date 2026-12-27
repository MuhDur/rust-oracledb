// Assertion-heavy test code intentionally panics on invariant violations.
#![allow(clippy::unwrap_used)]

//! Live tests for the end of a response. Before 23ai nothing on the wire marks
//! it. If the driver stops too early, the rest of the response answers the next
//! request, without an error; if too late, it waits forever. So each test here
//! sends another statement after the one it is about.
//!
//! The byte-by-byte tests without a database are `cut_responses.rs` in the
//! protocol crate and `version_cassettes.rs`.
//!
//! Run: PYO_TEST_CONNECT_STRING=localhost:1522/FREEPDB1 PYO_TEST_MAIN_USER=pythontest \
//!      PYO_TEST_MAIN_PASSWORD=pythontest \
//!      cargo test -p oracledb --test live_response_boundaries -- --ignored
extern crate oraclemcp_driver_cx as oracledb;

use asupersync::runtime::{reactor, RuntimeBuilder};
use asupersync::{time, Cx};
use oracledb::protocol::thin::{
    ExecuteOptions, QueryResult, QueryValue, CS_FORM_IMPLICIT, ORA_TYPE_NUM_BLOB,
};
use oracledb::protocol::ClientIdentity;
use oracledb::{ConnectOptions, Connection, PipelineRequest};

use std::time::Duration;

mod common;

/// Long enough for every statement here, and far shorter than waiting forever.
const TIMEOUT_MS: u32 = 10_000;

struct Session<'a> {
    cx: &'a Cx,
    connection: Connection,
    statements: u32,
}

impl Session<'_> {
    async fn execute(&mut self, sql: &str, prefetch_rows: u32) -> oracledb::Result<QueryResult> {
        let options = ExecuteOptions::default();
        let result = self
            .connection
            .execute_raw(self.cx, sql, prefetch_rows, &[], options, Some(TIMEOUT_MS))
            .await?;
        self.connection.release_cursor(result.cursor_id);
        Ok(result)
    }

    /// Fails if the connection is lost or answers with an earlier result.
    async fn check(&mut self, after: &str) {
        self.statements += 1;
        let expected = format!("answer {}", self.statements);
        let result = self
            .execute(&format!("select '{expected}' from dual"), 2)
            .await
            .unwrap_or_else(|error| panic!("after {after}: {error}"));
        let answer = result.cell(0, 0).and_then(QueryValue::as_text);
        assert_eq!(answer, Some(expected.as_str()), "after {after}");
    }
}

fn connect_options() -> ConnectOptions {
    let creds = common::live_creds_required();
    let identity = ClientIdentity::new("boundaries", "host", "user", "term", "rust").unwrap();
    ConnectOptions::new(creds.connect_string, creds.user, creds.password, identity)
}

fn with_session(body: impl AsyncFnOnce(&mut Session<'_>)) {
    let options = connect_options();
    let runtime = RuntimeBuilder::current_thread()
        .with_reactor(reactor::create_reactor().unwrap())
        .build()
        .unwrap();
    runtime.block_on(async {
        let cx = &Cx::current().unwrap();
        let connection = Connection::connect(cx, options).await.expect("connect");
        let mut session = Session {
            cx,
            connection,
            statements: 0,
        };
        body(&mut session).await;
        session.connection.close(cx).await.expect("close");
    });
}

/// Every response length around the size of a packet (8 KiB), so that each byte
/// of what follows the values comes last in a packet once.
#[test]
#[ignore]
fn responses_of_every_length_leave_the_connection_in_step() {
    with_session(async |session| {
        for length in 6_000..=9_000_usize {
            let widths = [length.min(4_000), length.saturating_sub(4_000).min(4_000)];
            let widths = [widths[0], widths[1], length.saturating_sub(8_000)];
            let columns = ["a", "b", "c"]
                .into_iter()
                .zip(widths)
                .map(|(name, width)| format!("rpad('{name}', {width}, '{name}') {name}"))
                .collect::<Vec<_>>();
            let sql = format!("select {} from dual", columns.join(", "));
            let result = session
                .execute(&sql, 2)
                .await
                .unwrap_or_else(|error| panic!("{length} characters: {error}"));
            for (column, width) in widths.into_iter().enumerate() {
                let value = result.cell(0, column).and_then(QueryValue::as_text);
                assert_eq!(value.map_or(0, str::len), width, "{length} characters");
            }
            session.check(&format!("{length} characters")).await;
        }
    });
}

/// Column names that cross a packet boundary at each of their bytes.
#[test]
#[ignore]
fn names_with_accents_may_cross_a_packet_boundary() {
    with_session(async |session| {
        for shift in 1..=110 {
            let mut sql = format!("select 0 \"{}\"", "x".repeat(shift));
            for column in 0..400 {
                sql += &format!(", {column} \"{column}Quantité\"");
            }
            sql += " from dual";
            let result = session
                .execute(&sql, 2)
                .await
                .unwrap_or_else(|error| panic!("first name {shift} long: {error}"));
            assert_eq!(result.columns.len(), 401);
            assert_eq!(result.columns[400].name(), "399Quantité");
            session.check(&format!("a first name of {shift}")).await;
        }
    });
}

/// Before 21c the row count is the last byte of the response, and 19 is also
/// the message with which a server asks for more.
#[test]
#[ignore]
fn every_row_count_ends_the_response() {
    with_session(async |session| {
        for rows in (1..=40).chain([274, 275, 276, 285, 531]) {
            // PLAN_TABLE is there for everyone, and private to the session.
            let sql = format!(
                "insert into plan_table (plan_id) select level from dual connect by level <= {rows}"
            );
            let result = session
                .execute(&sql, 1)
                .await
                .unwrap_or_else(|error| panic!("{rows} rows: {error}"));
            assert_eq!(result.row_count, rows);
            session.check(&format!("{rows} rows")).await;
        }
        session.connection.rollback(session.cx).await.unwrap();
    });
}

/// Error texts of every length, so that each byte before and in them comes last
/// in a packet, and errors that interrupt rows already on their way.
#[test]
#[ignore]
fn errors_end_the_response_wherever_they_come() {
    with_session(async |session| {
        for length in 1..=2_000 {
            let sql =
                format!("begin raise_application_error(-20001, rpad('x', {length}, 'x')); end;");
            let error = session.execute(&sql, 1).await.expect_err("raised");
            let text = format!("ORA-20001: {}", "x".repeat(length));
            assert!(error.to_string().contains(&text), "{length}: {error}");
            session.check(&format!("an error of {length}")).await;
        }
        for width in [100, 1_000, 2_000, 3_989, 4_000] {
            for row in [6, 7, 20, 60, 90] {
                let sql = format!(
                    "select rpad('x', {width}, 'x') a, 1 / ({row} - level) b \
                     from dual connect by level <= 100"
                );
                let error = session.execute(&sql, 100).await.expect_err("row fails");
                let what = format!("row {row} of width {width}");
                assert!(error.to_string().contains("ORA-01476"), "{what}: {error}");
                session.check(&what).await;
            }
        }
    });
}

/// A pipeline given up while an operation of it fails. The next statement may
/// report that the session is closed, but must never get another answer.
#[test]
#[ignore]
fn a_pipeline_given_up_never_answers_the_next_statement() {
    with_session(async |session| {
        if !session.connection.supports_pipelining() {
            eprintln!("skipped: no pipelining before 23ai");
            return;
        }
        let slow = |rows: u32| {
            let sql = format!(
                "select count(*) from (select 1 from dual connect by level <= {rows}) a, \
                 (select 1 from dual connect by level <= {rows}) b"
            );
            PipelineRequest::execute(sql, Vec::new(), 2)
        };
        let fails = || PipelineRequest::execute("select 1/0 from dual", Vec::new(), 2);
        let pipeline = [slow(300), fails(), slow(900), fails(), slow(300)];
        let mut given_up = 0;
        for round in 0..60 {
            let cx = session.cx;
            let wait = Duration::from_micros(200 + round * 400);
            let run = Box::pin(session.connection.run_pipeline(cx, &pipeline, true));
            if time::timeout(time::wall_now(), wait, run).await.is_err() {
                given_up += 1;
                assert!(session.connection.is_dead(), "after {wait:?}");
                let next = session.execute("select 'next' from dual", 2).await;
                assert!(
                    matches!(next, Err(oracledb::Error::ConnectionClosed(_))),
                    "after {wait:?}: {next:?}"
                );
            }
            session.connection = Connection::connect(cx, connect_options())
                .await
                .expect("connect");
        }
        assert!(given_up > 0, "no pipeline was given up");
    });
}

/// A read whose data end where a packet does must still wait for its last
/// message, or the next read returns no data and the amount of this one.
#[test]
#[ignore]
fn lob_reads_of_every_length_leave_the_connection_in_step() {
    with_session(async |session| {
        let cx = session.cx;
        let data = (0..9_000_u32)
            .map(|at| u8::try_from(at % 251).unwrap())
            .collect::<Vec<_>>();
        let connection = &mut session.connection;
        let lob = connection
            .create_temp_lob(cx, ORA_TYPE_NUM_BLOB, CS_FORM_IMPLICIT)
            .await
            .expect("temporary BLOB");
        connection
            .write_lob(cx, &lob.locator, 1, &data)
            .await
            .expect("write");
        for amount in 7_800..=8_400_usize {
            for amount in [amount, 5] {
                let read = connection
                    .read_lob(cx, &lob.locator, 1, amount as u64)
                    .await
                    .unwrap_or_else(|error| panic!("{amount} bytes: {error}"));
                assert_eq!(read.data.as_deref(), Some(&data[..amount]), "{amount}");
                assert_eq!(read.amount, amount as u64);
            }
        }
        session.check("the reads").await;
    });
}
