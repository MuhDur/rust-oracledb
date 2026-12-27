//! Before 23ai nothing on the wire marks the end of a response: the driver
//! reads packets until the response parses. So a parser that takes a part of a
//! response for all of it loses the rest, and the rest answers the next
//! request. Every parser gets every response cut at every byte here.
#![forbid(unsafe_code)]

extern crate oraclemcp_driver_cx_protocol as oracledb_protocol;

use std::fmt::Debug;

use oracledb_protocol::dpl::{
    parse_direct_path_prepare_response, parse_direct_path_simple_response,
};
use oracledb_protocol::thin::aq::{
    parse_aq_array_response, parse_aq_deq_response, parse_aq_enq_response, AqPayloadKind,
};
use oracledb_protocol::thin::{
    auth_response_is_complete, fast_auth_response_is_complete, parse_auth_response,
    parse_auth_response_for_version, parse_fetch_response_with_context,
    parse_lob_create_temp_response, parse_lob_free_temp_response, parse_lob_read_response,
    parse_lob_trim_response, parse_lob_write_response, parse_plain_function_response,
    parse_query_response, parse_query_response_borrowed, parse_query_response_with_binds,
    parse_subscribe_response, parse_tpc_change_state_response, parse_tpc_switch_response,
    parse_tpc_txn_switch_response, BindValue, ClientCapabilities, QueryValue, CS_FORM_IMPLICIT,
    ORA_TYPE_NUM_NUMBER, ORA_TYPE_NUM_VARCHAR, TNS_AQ_ARRAY_DEQ, TNS_AQ_ARRAY_ENQ,
};
use oracledb_protocol::wire::ProtocolLimits;
use oracledb_protocol::{ProtocolError, Result};

const RESPONSES: &str = include_str!("golden/classic_responses.txt");
const END_OF_RESPONSE: u8 = 29;

struct Server {
    name: &'static str,
    capabilities: ClientCapabilities,
}

const SERVERS: [Server; 2] = [server("18", 11), server("21", 16)];

const fn server(name: &'static str, ttc_field_version: u8) -> Server {
    Server {
        name,
        capabilities: ClientCapabilities {
            ttc_field_version,
            max_string_size: 32_767,
            charset_id: 873,
            db_time_zone: oracledb_protocol::thin::DbTimeZone::UTC,
        },
    }
}

fn recorded(server: &Server, operation: &str) -> Vec<u8> {
    let hex = RESPONSES
        .lines()
        .filter(|line| !line.starts_with('#'))
        .find_map(|line| {
            let mut fields = line.split(' ');
            (fields.next() == Some(server.name) && fields.next() == Some(operation))
                .then(|| fields.next().expect("bytes"))
        })
        .unwrap_or_else(|| panic!("no recorded {operation} of {}", server.name));
    from_hex(hex).collect()
}

fn from_hex(hex: &str) -> impl Iterator<Item = u8> + '_ {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
}

/// Every part of `response` is incomplete, and all of it is not. The marker a
/// server with the end-of-response protocol adds changes nothing.
fn check<T: Debug>(what: &str, response: &[u8], parse: impl Fn(&[u8]) -> Result<T>) -> Result<T> {
    for end in 0..response.len() {
        match parse(&response[..end]) {
            Err(error) if error.is_incomplete_response() => {}
            other => panic!("{what}: {end} of {} bytes gave {other:?}", response.len()),
        }
    }
    let whole = parse(response);
    assert!(
        !matches!(&whole, Err(error) if error.is_incomplete_response()),
        "{what}: {whole:?}"
    );
    let mut marked = response.to_vec();
    marked.push(END_OF_RESPONSE);
    assert_eq!(format!("{:?}", parse(&marked)), format!("{whole:?}"));
    whole
}

fn check_recorded<T: Debug>(
    server: &Server,
    operation: &str,
    parse: impl Fn(&[u8]) -> Result<T>,
) -> Result<T> {
    let what = format!("{operation} of {}", server.name);
    check(&what, &recorded(server, operation), parse)
}

fn server_error<T: Debug>(result: Result<T>) -> String {
    match result {
        Err(ProtocolError::ServerErrorInfo(info)) => info.message.clone(),
        Err(ProtocolError::ServerError(message)) => message,
        other => panic!("expected an Oracle error, got {other:?}"),
    }
}

#[test]
fn queries_and_statements() {
    for server in &SERVERS {
        let caps = server.capabilities;
        let query = |bytes: &[u8]| parse_query_response(bytes, caps);

        let first = check_recorded(server, "query.0", query).expect("rows");
        let row = first.rows.last().map(Vec::as_slice);
        let rest = check_recorded(server, "query.1", |bytes| {
            parse_fetch_response_with_context(bytes, caps, &first.columns, row)
        })
        .expect("more rows");
        assert_eq!(first.rows.len() + rest.rows.len(), 5);
        let borrowed = check_recorded(server, "query.1", |bytes| {
            parse_query_response_borrowed(bytes, caps, &first.columns, row)
                .map(|result| result.batch.row_count())
        })
        .expect("borrowed rows");
        assert_eq!(borrowed, rest.rows.len());

        let names = check_recorded(server, "names", query).expect("rows");
        assert_eq!(names.columns[0].name(), "Quantité");
        assert_eq!(names.columns[1].name(), "x".repeat(100));

        let inserted = check_recorded(server, "insert19", query).expect("row count");
        assert_eq!(inserted.row_count, 19);

        for (operation, code) in [
            ("syntax_error", "ORA-00900"),
            ("dbms_output_error", "ORA-20001"),
        ] {
            let message = server_error(check_recorded(server, operation, query));
            assert!(message.starts_with(code), "{message}");
        }
        let first = check_recorded(server, "fetch_error.0", query).expect("rows");
        let row = first.rows.last().map(Vec::as_slice);
        let message = server_error(check_recorded(server, "fetch_error.1", |bytes| {
            parse_fetch_response_with_context(bytes, caps, &first.columns, row)
        }));
        assert!(message.starts_with("ORA-01476"), "{message}");
    }
}

#[test]
fn values_returned_through_binds() {
    for server in &SERVERS {
        let types = [
            (ORA_TYPE_NUM_NUMBER, 0, 22),
            (ORA_TYPE_NUM_VARCHAR, CS_FORM_IMPLICIT, 4000),
        ];
        let out = types.map(|(ora_type_num, csfrm, buffer_size)| BindValue::Output {
            ora_type_num,
            csfrm,
            buffer_size,
        });
        let result = check_recorded(server, "plsql_out", |bytes| {
            parse_query_response_with_binds(bytes, server.capabilities, &out)
        })
        .expect("OUT values");
        assert_eq!(result.out_values.len(), 2);
        assert_eq!(
            result.out_values[1],
            (1, Some(QueryValue::Text("out".to_string())))
        );

        let returned = types.map(
            |(ora_type_num, csfrm, buffer_size)| BindValue::ReturnOutput {
                ora_type_num,
                csfrm,
                buffer_size,
            },
        );
        let result = check_recorded(server, "returning", |bytes| {
            parse_query_response_with_binds(bytes, server.capabilities, &returned)
        })
        .expect("returned values");
        assert_eq!(result.return_values.len(), 2);
        assert_eq!(result.return_values[1].1.len(), 3);
    }
}

#[test]
fn plain_functions() {
    for server in &SERVERS {
        for operation in ["commit", "rollback", "ping"] {
            let in_transaction = check_recorded(server, operation, |bytes| {
                parse_plain_function_response(bytes, server.capabilities)
            });
            assert!(!in_transaction.expect("answer"));
        }
    }
}

/// In a pipeline the token of the operation comes first.
#[test]
fn a_commit_in_a_pipeline() {
    for server in &SERVERS {
        for (answer, refused) in [("commit", false), ("syntax_error", true)] {
            let mut response = vec![33, 1, 3];
            response.extend(recorded(server, answer));
            let result = check(answer, &response, |bytes| {
                parse_plain_function_response(bytes, server.capabilities)
            });
            assert_eq!(result.is_err(), refused, "{result:?}");
        }
    }
}

/// Oracle warns in this form of a password that expires soon.
#[test]
fn warnings_are_no_end_of_a_response() {
    let text = b"ORA-28002: the password will expire within 5 days\n";
    let length = u8::try_from(text.len()).expect("short text");
    let mut warning = vec![15, 2, 0x6d, 0x62, 1, length, 0, length];
    warning.extend_from_slice(text);
    for server in &SERVERS {
        let version = server.capabilities.ttc_field_version;
        let response = [&warning[..], &recorded(server, "commit")].concat();
        check("function", &response, |bytes| {
            parse_plain_function_response(bytes, server.capabilities)
        })
        .expect("done");
        check("login", &response, |bytes| {
            parse_auth_response_for_version(bytes, version, ProtocolLimits::DEFAULT)
        })
        .expect("logged in");
    }
}

#[test]
fn lobs() {
    for server in &SERVERS {
        let caps = server.capabilities;
        let locator = [0_u8; 40];
        for operation in ["lob_create", "clob_create"] {
            let created = check_recorded(server, operation, |bytes| {
                parse_lob_create_temp_response(bytes, caps)
            });
            assert_eq!(created.expect("locator").locator.len(), 40);
        }
        for operation in ["lob_write", "clob_write"] {
            check_recorded(server, operation, |bytes| {
                parse_lob_write_response(bytes, caps, &locator)
            })
            .expect("written");
            // Freeing one is answered in the same form.
            check_recorded(server, operation, |bytes| {
                parse_lob_free_temp_response(bytes, caps, locator.len())
            })
            .expect("freed");
        }
        for (operation, data) in [
            ("lob_read", Some("0123456789".repeat(30).into_bytes())),
            ("lob_read_empty", None),
        ] {
            let read = check_recorded(server, operation, |bytes| {
                parse_lob_read_response(bytes, caps, &locator)
            })
            .expect("data");
            assert_eq!(read.data.filter(|data| !data.is_empty()), data);
        }
        check_recorded(server, "clob_read", |bytes| {
            parse_lob_read_response(bytes, caps, &locator)
        })
        .expect("text");
        for operation in ["lob_size", "lob_trim"] {
            check_recorded(server, operation, |bytes| {
                parse_lob_trim_response(bytes, caps, &locator)
            })
            .expect("amount");
        }
    }
}

#[test]
fn queues() {
    let kind = AqPayloadKind::Raw;
    for server in &SERVERS {
        let caps = server.capabilities;
        let id = check_recorded(server, "aq_enq", |bytes| parse_aq_enq_response(bytes, caps));
        assert_eq!(id.expect("message id").expect("message id").len(), 16);
        for (operation, found) in [("aq_deq", true), ("aq_deq_empty", false)] {
            let result = check_recorded(server, operation, |bytes| {
                parse_aq_deq_response(bytes, caps, &kind)
            });
            assert_eq!(result.expect("message").message.is_some(), found);
        }
        check_recorded(server, "aq_enq_many", |bytes| {
            parse_aq_array_response(bytes, caps, TNS_AQ_ARRAY_ENQ, 3, &kind)
        })
        .expect("message ids");
        for (operation, found) in [("aq_deq_many", 3), ("aq_deq_many_empty", 0)] {
            let result = check_recorded(server, operation, |bytes| {
                parse_aq_array_response(bytes, caps, TNS_AQ_ARRAY_DEQ, 5, &kind)
            });
            assert_eq!(result.expect("messages").deq_messages.len(), found);
        }
    }
}

#[test]
fn distributed_and_sessionless_transactions() {
    for server in &SERVERS {
        let caps = server.capabilities;
        for operation in ["tpc_begin", "tpc_end"] {
            let switched = check_recorded(server, operation, |bytes| {
                parse_tpc_switch_response(bytes, caps)
            });
            assert!(!switched.expect("context").context.is_empty());
            // The same function switches sessionless transactions.
            check_recorded(server, operation, |bytes| {
                parse_tpc_txn_switch_response(bytes, caps)
            })
            .expect("switched");
        }
        for operation in ["tpc_prepare", "tpc_rollback"] {
            check_recorded(server, operation, |bytes| {
                parse_tpc_change_state_response(bytes, caps)
            })
            .expect("state");
        }
    }
}

#[test]
fn direct_path_loads() {
    for server in &SERVERS {
        let caps = server.capabilities;
        let prepared = check_recorded(server, "dpl.0", |bytes| {
            parse_direct_path_prepare_response(bytes, caps)
        });
        assert_eq!(prepared.expect("columns").column_metadata.len(), 2);
        for operation in ["dpl.1", "dpl.2"] {
            check_recorded(server, operation, |bytes| {
                parse_direct_path_simple_response(bytes, caps)
            })
            .expect("loaded");
        }
    }
}

/// The recording of `thin/subscr.rs` without its end marker.
#[test]
fn subscriptions() {
    let mut response = vec![
        8, 1, 1, 0, 2, 1, 0x2E, 1, 1, 2, 1, 0x2E, 0, 0, 1, 1, 1, 54, 54,
    ];
    response.extend_from_slice(b"(ADDRESS=(PROTOCOL=TCP)(HOST=290ac0300387)(PORT=1521))");
    response.extend_from_slice(b"\x01\x0A\x0AOCI:EP:301\x09\x01\x01\x02\xDD\x48");
    let caps = server("23", 24).capabilities;
    let result = check("subscribe", &response, |bytes| {
        parse_subscribe_response(bytes, caps)
    })
    .expect("registration");
    assert_eq!(result.registration_id, 302);
    assert_eq!(result.client_id.as_deref(), Some(&b"OCI:EP:301"[..]));
}

/// The answer to the fast-auth bundle holds the answers to the messages in it.
/// 23ai marks its end, the first releases with fast auth do not. No recording
/// of those exists: this joins the three answers of the 18c handshake.
#[test]
fn fast_auth_without_an_end_marker() {
    let response = [
        include_str!("golden/pre23ai_xe18_protocol_negotiation_response.hex"),
        include_str!("golden/pre23ai_xe18_data_types_response.hex"),
        include_str!("golden/pre23ai_xe18_auth_phase_one_response.hex"),
    ]
    .concat()
    .split_whitespace()
    .flat_map(from_hex)
    .collect::<Vec<u8>>();
    for end in 0..=response.len() {
        let complete = fast_auth_response_is_complete(&response[..end], ProtocolLimits::DEFAULT);
        assert_eq!(
            complete.expect("completion"),
            end == response.len(),
            "{end}"
        );
    }
    let parsed = parse_auth_response(&response).expect("all three answers");
    assert!(parsed.capabilities.is_some() && parsed.db_time_zone.is_some());
    assert!(parsed.verifier_type.is_some());
}

/// From 21c on, every ERROR message has two more fields at its end, also the one
/// without an error that ends a login. Nothing in the bytes tells: here the
/// first field is not zero. The version does.
#[test]
fn a_login_that_ends_with_an_empty_error_message() {
    for server in &SERVERS {
        let version = server.capabilities.ttc_field_version;
        let limits = ProtocolLimits::DEFAULT;
        let mut response = recorded(server, "insert19");
        // The parameters before the message belong to the insert.
        let message = [4, 1, 2, 2];
        let error_at = response.windows(4).position(|bytes| bytes == message);
        response.drain(..error_at.expect("ERROR message"));
        check("login", &response, |bytes| {
            parse_auth_response_for_version(bytes, version, limits)
        })
        .expect("no error");
    }
}

#[test]
fn refused_logins() {
    for server in &SERVERS {
        let version = server.capabilities.ttc_field_version;
        let limits = ProtocolLimits::DEFAULT;
        let parse = |bytes: &[u8]| parse_auth_response_for_version(bytes, version, limits);
        let message = server_error(check_recorded(server, "login_refused", parse));
        assert!(message.starts_with("ORA-01017"), "{message}");
        let response = recorded(server, "login_refused");
        for end in 0..=response.len() {
            let complete = auth_response_is_complete(&response[..end], version, limits);
            assert_eq!(
                complete.expect("completion"),
                end == response.len(),
                "{end}"
            );
        }
    }
}
