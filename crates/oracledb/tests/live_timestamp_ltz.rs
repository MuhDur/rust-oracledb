//! Live test: a `TIMESTAMP WITH LOCAL TIME ZONE` value is the right instant,
//! as UTC fields, on every path that reads or writes one.
//!
//! The server sends and expects these values in the database time zone, so a
//! database at UTC cannot show a mistake: there the test prints why it skips
//! and checks nothing. Run it against a database created with, for example,
//! `ALTER DATABASE SET TIME_ZONE = '-03:30'` (then restarted). With a named
//! region such as `Europe/Vienna` it checks that values are refused with
//! `NamedDbTimeZone` and that the session stays usable: no cursor and no
//! transaction may get lost with the value. That part needs more rounds than
//! the server's OPEN_CURSORS, which is 300 unless it was changed.
//!
//! The user needs CREATE TABLE and CREATE TYPE and a quota. Gated behind
//! `#[ignore]` and the `PYO_TEST_*` environment like the other live tests:
//!
//! ```sh
//! cargo test -p oraclemcp-driver-cx --features arrow \
//!     --test live_timestamp_ltz -- --ignored --nocapture
//! ```

use asupersync::runtime::{reactor, RuntimeBuilder};
use asupersync::Cx;
extern crate oraclemcp_driver_cx as oracledb;

use oracledb::protocol::dpl::DirectPathColumnValue;
use oracledb::protocol::thin::{
    BindValue, DbTimeZone, ExecuteOptions, QueryResult, QueryValue, QueryValueRef,
    ORA_TYPE_NUM_CURSOR, ORA_TYPE_NUM_TIMESTAMP_LTZ,
};
use oracledb::protocol::{ClientIdentity, ProtocolError};
use oracledb::{decode_object, ConnectOptions, Connection, Error, PipelineRequest};

mod common;

/// `(year, month, day, hour, minute, second, nanosecond)` in UTC. The offsets
/// real databases use move most of these into another day, month or year.
type Utc = (i32, u8, u8, u8, u8, u8, u32);
const INSTANTS: [Utc; 7] = [
    (2026, 6, 1, 12, 0, 7, 123_456_789),
    (2024, 2, 29, 21, 30, 0, 500_000_000),
    (2024, 3, 1, 1, 15, 0, 0),
    (2024, 12, 31, 22, 0, 59, 999_999_999),
    (2025, 1, 1, 2, 0, 0, 1),
    (1999, 12, 31, 23, 59, 59, 0),
    (1582, 10, 15, 0, 30, 0, 0),
];

fn value((year, month, day, hour, minute, second, nanosecond): Utc) -> Option<QueryValue> {
    Some(QueryValue::DateTime {
        year,
        month,
        day,
        hour,
        minute,
        second,
        nanosecond,
    })
}

fn bind((year, month, day, hour, minute, second, nanosecond): Utc) -> BindValue {
    BindValue::Timestamp {
        ora_type_num: ORA_TYPE_NUM_TIMESTAMP_LTZ,
        year,
        month,
        day,
        hour,
        minute,
        second,
        nanosecond,
    }
}

fn text((year, month, day, hour, minute, second, nanosecond): Utc) -> String {
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{nanosecond:09}")
}

async fn run(
    conn: &mut Connection,
    cx: &Cx,
    sql: &str,
    binds: &[BindValue],
) -> oracledb::Result<QueryResult> {
    let rows = if binds.is_empty() {
        Vec::new()
    } else {
        vec![binds.to_vec()]
    };
    conn.execute_raw(cx, sql, 100, &rows, ExecuteOptions::default(), None)
        .await
}

async fn ok(conn: &mut Connection, cx: &Cx, sql: &str, binds: &[BindValue]) -> QueryResult {
    run(conn, cx, sql, binds)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn first_text(result: &QueryResult) -> String {
    match result.cell(0, 0) {
        Some(QueryValue::Text(text)) => text.clone(),
        other => panic!("expected text, got {other:?}"),
    }
}

/// The instants the server itself says rows `first_id..` hold, computed in SQL
/// so that the driver's conversion is not checked against itself.
async fn stored_utc(conn: &mut Connection, cx: &Cx, first_id: usize) -> Vec<String> {
    let sql = format!(
        "select to_char(sys_extract_utc(v), 'YYYY-MM-DD HH24:MI:SS.FF9') from ltz_live \
         where id >= {first_id} and id < {} order by id",
        first_id + 100
    );
    ok(conn, cx, &sql, &[])
        .await
        .rows
        .iter()
        .map(|row| match &row[0] {
            Some(QueryValue::Text(text)) => text.clone(),
            other => panic!("expected text, got {other:?}"),
        })
        .collect()
}

/// Reads row `id` through every path and returns what each one gave.
async fn read_everywhere(
    conn: &mut Connection,
    cx: &Cx,
    id: usize,
) -> Vec<(&'static str, oracledb::Result<Option<QueryValue>>)> {
    let cell = |result: oracledb::Result<QueryResult>| result.map(|r| r.cell(0, 0).cloned());
    let mut read = Vec::new();

    let sql = format!("select v from ltz_live where id = {id}");
    read.push(("column", cell(run(conn, cx, &sql, &[]).await)));

    let mut borrowed = None;
    let result = conn
        .for_each_row_ref(cx, &sql, 10, |row: &[Option<QueryValueRef<'_>>]| {
            borrowed = row[0].as_ref().map(QueryValueRef::to_owned_value);
            Ok(())
        })
        .await;
    read.push(("borrowed fetch", result.map(|()| borrowed)));

    let sql = format!(
        "select cast(v as timestamp(9) with local time zone) from ltz_live where id = {id}"
    );
    read.push(("expression", cell(run(conn, cx, &sql, &[]).await)));

    // A page after the first one, which is parsed by the FETCH path.
    let sql = format!(
        "select v from ltz_live, (select level from dual connect by level <= 3) where id = {id}"
    );
    let paged = async {
        let first = conn
            .execute_raw(cx, &sql, 1, &[], ExecuteOptions::default(), None)
            .await?;
        let next = conn
            .fetch_rows(cx, first.cursor_id, 1, first.rows.last().map(Vec::as_slice))
            .await?;
        assert_eq!(next.rows.len(), 1, "second page");
        Ok(next.cell(0, 0).cloned())
    }
    .await;
    read.push(("next page", paged));

    let output = BindValue::Output {
        ora_type_num: ORA_TYPE_NUM_TIMESTAMP_LTZ,
        csfrm: 0,
        buffer_size: 11,
    };
    let sql = format!("begin select v into :1 from ltz_live where id = {id}; end;");
    let out = run(conn, cx, &sql, &[output]).await;
    read.push(("OUT bind", out.map(|r| r.out_values[0].1.clone())));

    let returning = BindValue::ReturnOutput {
        ora_type_num: ORA_TYPE_NUM_TIMESTAMP_LTZ,
        csfrm: 0,
        buffer_size: 11,
    };
    let sql = format!("update ltz_live set id = id where id = {id} returning v into :1");
    let returned = run(conn, cx, &sql, &[returning]).await;
    read.push((
        "RETURNING",
        returned.map(|r| r.return_values[0].1[0].clone()),
    ));

    let sql = format!("select cursor(select v from ltz_live where id = {id}) from dual");
    let parent = ok(conn, cx, &sql, &[]).await;
    let Some(QueryValue::Cursor(cursor)) = parent.cell(0, 0) else {
        panic!("expected a nested cursor");
    };
    read.push(("REF CURSOR", cell(conn.fetch_cursor(cx, cursor, 10).await)));

    let sql =
        format!("select ltz_live_o({id}, v), ltz_live_c(null, v) from ltz_live where id = {id}");
    let objects = ok(conn, cx, &sql, &[]).await;
    let owner = first_text(&ok(conn, cx, "select user from dual", &[]).await);
    for (column, path, type_name) in [
        (0, "object attribute", "LTZ_LIVE_O"),
        (1, "collection element", "LTZ_LIVE_C"),
    ] {
        let object_type = conn
            .describe_object_type(cx, &owner, type_name)
            .await
            .expect("describe type");
        let Some(QueryValue::Object(object)) = objects.cell(0, column) else {
            panic!("expected an object in column {column}");
        };
        let decoded = decode_object(object, &object_type).map(|object| match object.elements() {
            Some(elements) => elements[1].clone(),
            None => object.attributes()[1].1.clone(),
        });
        read.push((path, decoded));
    }

    if conn.supports_pipelining() {
        let request = PipelineRequest::execute(
            format!("select v from ltz_live where id = {id}"),
            Vec::new(),
            10,
        );
        let mut results = conn
            .run_pipeline_decoded(cx, &[request], true)
            .await
            .expect("pipeline");
        read.push(("pipeline", cell(results.remove(0))));
    }
    read
}

#[cfg(feature = "arrow")]
async fn arrow_nanoseconds(conn: &mut Connection, cx: &Cx, last_id: usize) -> Vec<i64> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::TimestampNanosecondType;

    let batch = conn
        .fetch_all_record_batch(
            cx,
            &format!("select v from ltz_live where id between 1 and {last_id} order by id"),
            100,
            &oracledb::arrow::ArrowFetchOptions::default(),
        )
        .await
        .expect("arrow fetch");
    batch
        .column(0)
        .as_primitive::<TimestampNanosecondType>()
        .values()
        .to_vec()
}

async fn set_up(conn: &mut Connection, cx: &Cx) {
    for sql in [
        "drop table ltz_live purge",
        "drop type ltz_live_o",
        "drop type ltz_live_c",
    ] {
        let _ = run(conn, cx, sql, &[]).await;
    }
    for sql in [
        "create table ltz_live (id number, v timestamp(9) with local time zone)",
        "create type ltz_live_o as object (id number, v timestamp(9) with local time zone)",
        "create type ltz_live_c as varray(5) of timestamp(9) with local time zone",
    ] {
        ok(conn, cx, sql, &[]).await;
    }
    for (index, instant) in INSTANTS.into_iter().enumerate() {
        let sql = format!(
            "insert into ltz_live values ({}, timestamp '{} +00:00')",
            index + 1,
            text(instant)
        );
        ok(conn, cx, &sql, &[]).await;
    }
    conn.commit(cx).await.expect("commit");
}

async fn tear_down(conn: &mut Connection, cx: &Cx) {
    for sql in [
        "drop table ltz_live purge",
        "drop type ltz_live_o",
        "drop type ltz_live_c",
    ] {
        ok(conn, cx, sql, &[]).await;
    }
}

/// Values at the end of Oracle's year range and around the missing year 0, which
/// are in another year in the database time zone. The driver has to read what
/// the server stored, and the server what the driver wrote.
async fn check_range_ends(conn: &mut Connection, cx: &Cx) {
    // With other session time zones the server miscalculates some literals.
    ok(conn, cx, "alter session set time_zone = '+00:00'", &[]).await;
    let sql = "select v, dump(v), to_char(v, 'SYYYY-MM-DD HH24:MI:SS'), \
               to_char(cast(v as timestamp), 'SYYYY-MM-DD HH24:MI:SS') from ltz_live where id = 900";
    for (literal, utc) in [
        ("9999-12-31 23:59:59", (9999, 12, 31, 23, 59, 59, 0)),
        ("9999-12-30 12:00:00", (9999, 12, 30, 12, 0, 0, 0)),
        ("-4712-01-02 00:00:00", (-4712, 1, 2, 0, 0, 0, 0)),
        ("0001-01-01 00:00:00", (1, 1, 1, 0, 0, 0, 0)),
        ("-0001-12-31 23:59:59", (-1, 12, 31, 23, 59, 59, 0)),
    ] {
        ok(conn, cx, "delete from ltz_live where id = 900", &[]).await;
        let insert = format!("insert into ltz_live values (900, timestamp '{literal} +00:00')");
        ok(conn, cx, &insert, &[]).await;
        let stored = ok(conn, cx, sql, &[]).await.rows;
        println!("  {literal} stored {:?}", stored[0]);
        assert_eq!(stored[0][0], value(utc), "{literal}");

        ok(conn, cx, "update ltz_live set v = null where id = 900", &[]).await;
        let update = "update ltz_live set v = :1 where id = 900";
        ok(conn, cx, update, &[bind(utc)]).await;
        let written = ok(conn, cx, sql, &[]).await.rows;
        println!("  {literal} written {:?}", written[0]);
        assert_eq!(written, stored, "{literal}");
    }
    ok(conn, cx, "delete from ltz_live where id = 900", &[]).await;
    conn.commit(cx).await.expect("commit");
}

async fn check_fixed_offset(conn: &mut Connection, cx: &Cx) {
    check_range_ends(conn, cx).await;
    let expected: Vec<String> = INSTANTS.into_iter().map(text).collect();
    // The session time zone must not matter.
    for session_time_zone in ["+00:00", "-08:00", "+13:45", "America/New_York"] {
        let sql = format!("alter session set time_zone = '{session_time_zone}'");
        ok(conn, cx, &sql, &[]).await;
        ok(conn, cx, "delete from ltz_live where id > 99", &[]).await;

        for (index, instant) in INSTANTS.into_iter().enumerate() {
            for (path, read) in read_everywhere(conn, cx, index + 1).await {
                assert_eq!(
                    read.unwrap_or_else(|err| panic!("{path}: {err}")),
                    value(instant),
                    "{path}, session time zone {session_time_zone}, {}",
                    text(instant)
                );
            }

            // One bound row, and a value that goes in and comes back.
            let sql = format!("insert into ltz_live values ({}, :1)", index + 100);
            ok(conn, cx, &sql, &[bind(instant)]).await;
            let in_out = BindValue::InOut {
                value: Box::new(bind(instant)),
                out_buffer_size: 11,
            };
            let result = ok(
                conn,
                cx,
                "begin :1 := :1 + interval '0' second; end;",
                &[in_out],
            )
            .await;
            assert_eq!(result.out_values[0].1, value(instant), "IN OUT bind");
        }
        assert_eq!(stored_utc(conn, cx, 100).await, expected, "bound values");

        let rows: Vec<Vec<BindValue>> = INSTANTS
            .into_iter()
            .enumerate()
            .map(|(index, instant)| {
                vec![BindValue::Number((index + 200).to_string()), bind(instant)]
            })
            .collect();
        conn.execute_many(cx, "insert into ltz_live values (:1, :2)", rows.clone())
            .await
            .expect("execute_many");
        assert_eq!(stored_utc(conn, cx, 200).await, expected, "execute_many");

        if conn.supports_pipelining() {
            let request =
                PipelineRequest::execute("insert into ltz_live values (:1 + 100, :2)", rows, 1);
            let results = conn
                .run_pipeline_decoded(cx, &[request], false)
                .await
                .expect("pipeline");
            assert!(results[0].is_ok(), "{results:?}");
            assert_eq!(stored_utc(conn, cx, 300).await, expected, "pipeline insert");
        }

        // A direct path load needs the table without open changes.
        conn.commit(cx).await.expect("commit");
        let owner = first_text(&ok(conn, cx, "select user from dual", &[]).await);
        let rows: Vec<Vec<DirectPathColumnValue>> = INSTANTS
            .into_iter()
            .enumerate()
            .map(
                |(index, (year, month, day, hour, minute, second, nanosecond))| {
                    vec![
                        DirectPathColumnValue::Number((index + 400).to_string()),
                        DirectPathColumnValue::DateTime {
                            year,
                            month,
                            day,
                            hour,
                            minute,
                            second,
                            nanosecond,
                        },
                    ]
                },
            )
            .collect();
        conn.direct_path_load(
            cx,
            &owner,
            "LTZ_LIVE",
            &["ID".to_string(), "V".to_string()],
            &rows,
            100,
        )
        .await
        .expect("direct path load");
        assert_eq!(stored_utc(conn, cx, 400).await, expected, "direct path");
        conn.commit(cx).await.expect("commit");

        // 1582 does not fit into an Arrow nanosecond timestamp.
        #[cfg(feature = "arrow")]
        assert_eq!(
            arrow_nanoseconds(conn, cx, 6).await,
            [
                1_780_315_207_123_456_789,
                1_709_242_200_500_000_000,
                1_709_255_700_000_000_000,
                1_735_682_459_999_999_999,
                1_735_696_800_000_000_001,
                946_684_799_000_000_000,
            ],
            "arrow"
        );
    }
}

fn is_refusal(error: &Error) -> bool {
    matches!(
        error,
        Error::Protocol(ProtocolError::NamedDbTimeZone { .. })
    )
}

async fn check_named_region(conn: &mut Connection, cx: &Cx, dbtimezone: &str) {
    for (path, read) in read_everywhere(conn, cx, 1).await {
        let error = read.expect_err(path);
        assert!(is_refusal(&error), "{path}: {error}");
        assert!(error.to_string().contains(dbtimezone), "{path}: {error}");
        println!("  {path}: refused");
    }
    let error = run(
        conn,
        cx,
        "insert into ltz_live values (100, :1)",
        &[bind(INSTANTS[0])],
    )
    .await
    .expect_err("an LTZ bind must be refused");
    assert!(is_refusal(&error), "bind: {error}");

    // What the error message recommends does work, on the same session.
    let (year, month, day, hour, minute, second, nanosecond) = INSTANTS[0];
    let with_time_zone = BindValue::TimestampTz {
        year,
        month,
        day,
        hour,
        minute,
        second,
        nanosecond,
        offset_minutes: 0,
    };
    let insert = "insert into ltz_live values (100, :1)";
    ok(conn, cx, insert, &[with_time_zone]).await;
    assert_eq!(stored_utc(conn, cx, 100).await, [text(INSTANTS[0])]);
    ok(conn, cx, "alter session set time_zone = '+00:00'", &[]).await;
    let sql = "select cast(v as timestamp(9) with time zone), v from ltz_live where 1 = 0 \
               union all select cast(v as timestamp(9) with time zone), null from ltz_live \
               where id = 100";
    assert_eq!(
        ok(conn, cx, sql, &[]).await.rows,
        [[
            Some(QueryValue::TimestampTz {
                year,
                month,
                day,
                hour,
                minute,
                second,
                nanosecond,
                offset_minutes: 0,
            }),
            None
        ]],
        "the cast is readable, and so is a NULL in an LTZ column"
    );
    conn.ping(cx).await.expect("session still usable");

    check_refusals_lose_no_cursor(conn, cx).await;
    check_refusals_lose_no_transaction(conn, cx).await;
}

/// Each refusal happens after the server opened a cursor, or while the driver
/// builds a request that would have closed one. Losing it once per round ends
/// in ORA-01000.
async fn check_refusals_lose_no_cursor(conn: &mut Connection, cx: &Cx) {
    const ROUNDS: u32 = 320;
    for round in 0..ROUNDS {
        let sql = format!("select v, {round} from ltz_live where id = 1");
        let error = run(conn, cx, &sql, &[]).await.expect_err("refused read");
        assert!(is_refusal(&error), "read {round}: {error}");
    }
    println!("  {ROUNDS} refused reads: no cursor lost");

    for round in 0..ROUNDS {
        let binds = [
            BindValue::Output {
                ora_type_num: ORA_TYPE_NUM_CURSOR,
                csfrm: 0,
                buffer_size: 4,
            },
            BindValue::Output {
                ora_type_num: ORA_TYPE_NUM_TIMESTAMP_LTZ,
                csfrm: 0,
                buffer_size: 11,
            },
        ];
        let sql = "begin open :1 for select id from ltz_live; \
                   select v into :2 from ltz_live where id = 1; end;";
        let error = run(conn, cx, sql, &binds).await.expect_err("refused OUT");
        assert!(is_refusal(&error), "OUT {round}: {error}");
    }
    println!("  {ROUNDS} refused OUT values beside a REF CURSOR: no cursor lost");

    for round in 0..ROUNDS {
        let sql = format!("select {round} from dual");
        let cursor_id = ok(conn, cx, &sql, &[]).await.cursor_id;
        conn.close_cursor(cursor_id);
        let error = run(conn, cx, "select :1 from dual", &[bind(INSTANTS[0])])
            .await
            .expect_err("refused bind");
        assert!(is_refusal(&error), "bind {round}: {error}");
    }
    println!("  {ROUNDS} refused binds: no cursor lost");

    // The value is on a later page, long after the execute succeeded. The same
    // statement each time: while its first cursor counts as in use, every
    // further execute opens another one.
    #[cfg(feature = "arrow")]
    for round in 0..ROUNDS {
        let sql = "select cast(null as timestamp with local time zone) v from dual \
                   connect by level <= 4 union all select v from ltz_live where id = 1";
        let options = oracledb::arrow::ArrowFetchOptions::default();
        let result = match round % 3 {
            0 => conn.fetch_all_record_batch(cx, sql, 2, &options).await,
            1 => {
                conn.fetch_all_record_batch_columnar(cx, sql, 2, &options)
                    .await
            }
            _ => {
                let mut batches = conn
                    .fetch_record_batches(cx, sql, 2, &options)
                    .await
                    .expect("first page");
                loop {
                    match batches.next_batch(cx, conn).await {
                        Ok(Some(_)) => {}
                        Ok(None) => panic!("page {round}: no refusal"),
                        Err(error) => {
                            // The next statement can get the closed cursor's
                            // number, whose rows must not show up here.
                            ok(conn, cx, "select level from dual connect by level < 9", &[]).await;
                            let next = batches.next_batch(cx, conn).await;
                            assert!(matches!(next, Ok(None)), "page {round}: {next:?}");
                            break Err(error);
                        }
                    }
                }
            }
        };
        let error = result.expect_err("refused page");
        assert!(
            error.to_string().contains("named region"),
            "page {round}: {error}"
        );
    }
    #[cfg(feature = "arrow")]
    println!("  {ROUNDS} refused later pages: no cursor lost");
}

/// The server has run the statement whose value is refused. The caller must be
/// able to see the open transaction and to end it either way.
async fn check_refusals_lose_no_transaction(conn: &mut Connection, cx: &Cx) {
    let update = "update ltz_live set id = id + 1000 where id = 1 returning v into :1";
    let output = BindValue::ReturnOutput {
        ora_type_num: ORA_TYPE_NUM_TIMESTAMP_LTZ,
        csfrm: 0,
        buffer_size: 11,
    };
    let count = "select to_char(count(*)) from ltz_live where id = 1001";
    conn.commit(cx).await.expect("commit");
    for (commit, moved) in [(false, "0"), (true, "1")] {
        assert!(!conn.transaction_in_progress());
        let error = run(conn, cx, update, std::slice::from_ref(&output))
            .await
            .expect_err("refused RETURNING");
        assert!(is_refusal(&error), "RETURNING: {error}");
        assert!(
            conn.transaction_in_progress(),
            "the update is not committed"
        );
        assert_eq!(first_text(&ok(conn, cx, count, &[]).await), "1");
        if commit {
            conn.commit(cx).await.expect("commit");
            // Only a commit survives this.
            conn.rollback(cx).await.expect("rollback");
        } else {
            conn.rollback(cx).await.expect("rollback");
        }
        assert!(!conn.transaction_in_progress());
        assert_eq!(first_text(&ok(conn, cx, count, &[]).await), moved);
        println!("  refused RETURNING, then commit={commit}: {moved} row changed");
    }

    if conn.supports_pipelining() {
        let update = "update ltz_live set id = id + 1000 where id = 2 returning v into :1";
        let refused = PipelineRequest::execute(update, vec![vec![output]], 1);
        let results = conn
            .run_pipeline_decoded(cx, &[refused], true)
            .await
            .expect("pipeline");
        assert!(results[0].as_ref().is_err_and(is_refusal), "{results:?}");
        assert!(conn.transaction_in_progress(), "pipelined update");
        conn.rollback(cx).await.expect("rollback");

        // An operation that cannot be built stops the pipeline before its
        // first packet, so the delete does not run.
        let requests = [
            PipelineRequest::execute("delete from ltz_live", Vec::new(), 1),
            PipelineRequest::execute(
                "insert into ltz_live values (500, :1)",
                vec![vec![bind(INSTANTS[0])]],
                1,
            ),
        ];
        let error = conn
            .run_pipeline_decoded(cx, &requests, true)
            .await
            .expect_err("refused pipeline bind");
        assert!(is_refusal(&error), "pipeline bind: {error}");
        assert_eq!(first_text(&ok(conn, cx, count, &[]).await), "1");
        assert!(!conn.transaction_in_progress());
        println!("  pipeline: transaction kept, nothing sent for a refused bind");
    }
}

#[test]
#[ignore = "requires a live Oracle database that is not at UTC"]
fn timestamp_ltz_is_the_right_instant_on_every_path() {
    let reactor = reactor::create_reactor().expect("native reactor should build for live I/O");
    let runtime = RuntimeBuilder::current_thread()
        .with_reactor(reactor)
        .build()
        .expect("current-thread Asupersync runtime should build");

    runtime.block_on(async {
        let cx = Cx::current().expect("block_on installs an ambient Cx");
        let common::LiveCreds {
            connect_string,
            user,
            password,
        } = common::live_creds_required();
        let identity =
            ClientIdentity::new("ltz", "host", "user", "term", "rust").expect("identity");
        let options = ConnectOptions::new(connect_string, user, password, identity);
        let mut conn = Connection::connect(&cx, options).await.expect("connect");

        let dbtimezone = first_text(&ok(&mut conn, &cx, "select dbtimezone from dual", &[]).await);
        let db_time_zone = conn.db_time_zone();
        println!("DBTIMEZONE {dbtimezone}, driver: {db_time_zone:?}");
        if ["+00:00", "-00:00", "UTC"].contains(&dbtimezone.as_str()) {
            assert_eq!(db_time_zone, DbTimeZone::UTC);
            println!(
                "SKIP timestamp_ltz_is_the_right_instant_on_every_path: DBTIMEZONE is UTC, \
                 so database time and UTC are the same and nothing can go wrong here; \
                 run it against a database with another DBTIMEZONE"
            );
            return;
        }

        set_up(&mut conn, &cx).await;
        if dbtimezone.starts_with(['+', '-']) {
            check_fixed_offset(&mut conn, &cx).await;
        } else {
            check_named_region(&mut conn, &cx, &dbtimezone).await;
        }
        tear_down(&mut conn, &cx).await;
        conn.close(&cx).await.expect("close");
    });
}
