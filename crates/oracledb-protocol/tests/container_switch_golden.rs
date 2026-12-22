#![forbid(unsafe_code)]

//! What the server reports when a statement changes the container.
//!
//! LAB CAPTURES ONLY, taken on 2026-12-22 with `ORACLEDB_TRACE_QUERY=1` from the
//! 23ai lab server (`oraclemcp-train012-free23`), session of SYSTEM in CDB$ROOT:
//!
//! - `container_switch_refused_response.hex` answers
//!   `alter session set container=OPTTZ`. The session stays in CDB$ROOT.
//! - `container_switch_plsql_response.hex` answers
//!   `begin execute immediate 'alter session set container=OPTTZ'; end;`. The
//!   session is in OPTTZ afterwards.
//!
//! Both fail with ORA-24964, so only the reported container tells them apart.

extern crate oraclemcp_driver_cx_protocol as oracledb_protocol;

use oracledb_protocol::thin::{parse_query_response, ClientCapabilities};
use oracledb_protocol::{ProtocolError, ServerErrorDetails};

/// `AUTH_DB_ID` of a login to CDB$ROOT and to OPTTZ on that server.
const CDB_ROOT_DB_ID: u32 = 1_506_701_346;
const OPTTZ_DB_ID: u32 = 1_073_356_402;

fn server_error(hex: &str) -> ServerErrorDetails {
    let hex: String = hex.split_whitespace().collect();
    let payload: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex digit"))
        .collect();
    match parse_query_response(&payload, ClientCapabilities::default()) {
        Err(ProtocolError::ServerErrorInfo(details)) => *details,
        other => panic!("expected a server error, got {other:?}"),
    }
}

#[test]
fn a_refused_switch_reports_the_original_container() {
    let details = server_error(include_str!("golden/container_switch_refused_response.hex"));
    assert_eq!(details.code, 24964);
    assert_eq!(details.container_db_id, Some(CDB_ROOT_DB_ID));
}

#[test]
fn a_switch_inside_plsql_reports_the_new_container() {
    let details = server_error(include_str!("golden/container_switch_plsql_response.hex"));
    assert_eq!(details.code, 24964);
    assert_eq!(details.container_db_id, Some(OPTTZ_DB_ID));
}
