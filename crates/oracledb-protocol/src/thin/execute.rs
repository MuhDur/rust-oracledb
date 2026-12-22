#![forbid(unsafe_code)]

use super::*;

pub fn build_execute_query_payload(
    sql: &str,
    prefetch_rows: u32,
    ttc_field_version: u8,
) -> Result<Vec<u8>> {
    build_execute_query_payload_with_seq(sql, prefetch_rows, 1, ttc_field_version)
}

pub fn build_execute_query_payload_with_seq(
    sql: &str,
    prefetch_rows: u32,
    seq_num: u8,
    ttc_field_version: u8,
) -> Result<Vec<u8>> {
    build_execute_payload_with_seq(sql, prefetch_rows, seq_num, true, ttc_field_version)
}

pub fn build_execute_payload_with_seq(
    sql: &str,
    prefetch_rows: u32,
    seq_num: u8,
    is_query: bool,
    ttc_field_version: u8,
) -> Result<Vec<u8>> {
    build_execute_payload_with_binds_with_seq(
        sql,
        prefetch_rows,
        seq_num,
        is_query,
        &[],
        ttc_field_version,
    )
}

pub fn build_execute_payload_with_binds_with_seq(
    sql: &str,
    prefetch_rows: u32,
    seq_num: u8,
    is_query: bool,
    binds: &[BindValue],
    ttc_field_version: u8,
) -> Result<Vec<u8>> {
    let bind_rows = if binds.is_empty() {
        Vec::new()
    } else {
        vec![binds.to_vec()]
    };
    build_execute_payload_with_bind_rows_with_seq(
        sql,
        prefetch_rows,
        seq_num,
        is_query,
        &bind_rows,
        ttc_field_version,
    )
}

pub fn build_execute_payload_with_bind_rows_with_seq(
    sql: &str,
    prefetch_rows: u32,
    seq_num: u8,
    is_query: bool,
    bind_rows: &[Vec<BindValue>],
    ttc_field_version: u8,
) -> Result<Vec<u8>> {
    build_execute_payload_with_bind_rows_and_options_with_seq(
        sql,
        prefetch_rows,
        seq_num,
        is_query,
        bind_rows,
        ExecuteOptions::default(),
        ttc_field_version,
    )
}

/// Execute message with an explicit pipeline token; pipelined operations
/// carry tokens 1..N (impl/thin/connection.pyx `_create_messages_for_pipeline`),
/// everything else carries 0.
pub fn build_execute_payload_with_bind_rows_with_seq_and_token(
    sql: &str,
    prefetch_rows: u32,
    seq_num: u8,
    is_query: bool,
    bind_rows: &[Vec<BindValue>],
    token_num: u64,
    ttc_field_version: u8,
) -> Result<Vec<u8>> {
    build_execute_payload_with_bind_rows_and_options_with_seq(
        sql,
        prefetch_rows,
        seq_num,
        is_query,
        bind_rows,
        ExecuteOptions {
            token_num,
            ..ExecuteOptions::default()
        },
        ttc_field_version,
    )
}

/// Builds a close-cursors piggyback message (reference
/// `_write_close_cursors_piggyback` + `write_cursors_to_close`); it is
/// prepended to the next regular message in the same data packet and
/// consumes a TTC sequence number of its own.
pub fn build_close_cursors_piggyback(
    cursor_ids: &[u32],
    seq_num: u8,
    ttc_field_version: u8,
) -> Vec<u8> {
    let mut writer = TtcWriter::new();
    writer.write_piggyback_header(TNS_FUNC_CLOSE_CURSORS, seq_num, ttc_field_version);
    writer.write_u8(1); // pointer
    writer.write_ub4(u32::try_from(cursor_ids.len()).unwrap_or(u32::MAX));
    for cursor_id in cursor_ids {
        writer.write_ub4(*cursor_id);
    }
    writer.into_bytes()
}

pub fn build_execute_payload_with_bind_rows_and_options_with_seq(
    sql: &str,
    prefetch_rows: u32,
    seq_num: u8,
    is_query: bool,
    bind_rows: &[Vec<BindValue>],
    exec_options: ExecuteOptions,
    ttc_field_version: u8,
) -> Result<Vec<u8>> {
    let sql_bytes = sql.as_bytes();
    let sql_len =
        u32::try_from(sql_bytes.len()).map_err(|_| ProtocolError::InvalidPacketLength {
            length: sql_bytes.len(),
            minimum: 0,
        })?;
    let bind_count = bind_rows.first().map_or(0, Vec::len);
    for row in bind_rows {
        if row.len() != bind_count {
            return Err(ProtocolError::TtcDecode("inconsistent bind row width"));
        }
    }
    let bind_count = u32::try_from(bind_count).map_err(|_| ProtocolError::InvalidPacketLength {
        length: bind_count,
        minimum: 0,
    })?;
    let bind_row_count =
        u32::try_from(bind_rows.len()).map_err(|_| ProtocolError::InvalidPacketLength {
            length: bind_rows.len(),
            minimum: 0,
        })?;
    // Preallocate the writer so the small per-field `write_*` pushes do not grow
    // the backing `Vec` through several doublings (each a heap allocation). The
    // fixed message header + the inline SQL bytes dominate the no-bind/small-bind
    // common case (e.g. `select 1 from dual` is 87 bytes total); bind columns add
    // their own bytes and may still grow the buffer, but the hot small-statement
    // path now builds in a single allocation. The written bytes are unchanged —
    // this is a pure allocation optimization (see `TtcWriter::with_capacity`).
    let writer_capacity = 96 + sql_bytes.len();
    let mut writer = TtcWriter::with_capacity(writer_capacity);
    writer.write_function_code_with_seq(TNS_FUNC_EXECUTE, seq_num);
    // The ub8 pipeline token exists only when the negotiated field version is
    // >= 23.1 ext 1 (reference messages/base.pyx `_write_function_code`); a
    // pre-23ai server parses a stray token as message content (ORA-03120).
    // Pipelining only happens on 23ai-negotiated connections, so a nonzero
    // token is never dropped here.
    if version_gates::writes_pipeline_token(ttc_field_version) {
        writer.write_ub8(exec_options.token_num);
    } else {
        debug_assert_eq!(
            exec_options.token_num, 0,
            "pipeline tokens require a 23ai-negotiated connection"
        );
    }

    let is_plsql = statement_is_plsql(sql);
    let parse_only = exec_options.parse_only;
    // a fresh parse is required when the statement has no open server cursor
    // or is DDL (reference execute.pyx:88-89)
    let needs_parse = exec_options.cursor_id == 0 || crate::sql::statement_is_ddl(sql);
    // a scroll request only repositions the open cursor and fetches; the
    // EXECUTE/BIND options are suppressed (reference execute.pyx:82-84,105)
    let scroll_operation = exec_options.scroll_operation;
    let mut options = 0;
    if needs_parse {
        options |= TNS_EXEC_OPTION_PARSE;
    }
    if !parse_only && !scroll_operation {
        options |= TNS_EXEC_OPTION_EXECUTE;
    }
    if is_query {
        if parse_only {
            options |= TNS_EXEC_OPTION_DESCRIBE;
        } else if !exec_options.no_prefetch {
            // reference execute.pyx:99 gates FETCH on `not stmt._no_prefetch`;
            // a no-prefetch statement (VECTOR columns) leaves the rows to be
            // retrieved by the follow-up define-fetch instead.
            options |= TNS_EXEC_OPTION_FETCH;
        }
    }
    if bind_count > 0 && !scroll_operation {
        options |= TNS_EXEC_OPTION_BIND;
    }
    if is_plsql {
        if bind_count > 0 {
            options |= TNS_EXEC_OPTION_PLSQL_BIND;
        }
    } else if !parse_only {
        options |= TNS_EXEC_OPTION_NOT_PLSQL;
    }
    if exec_options.batcherrors {
        options |= TNS_EXEC_OPTION_BATCH_ERRORS;
    }
    let num_iters = if is_query && !parse_only {
        prefetch_rows
    } else {
        1
    };
    // al8i4[1]: queries report 0 on first execute and the iteration count on
    // re-execute of an open cursor (execute.pyx:187-193)
    let exec_count = if parse_only {
        0
    } else if is_query {
        if exec_options.cursor_id == 0 {
            0
        } else {
            num_iters
        }
    } else {
        bind_row_count.max(1)
    };
    let query_flag = u32::from(is_query);
    // reference sets the implicit-resultset flag on every full execute with
    // SQL (execute.pyx:81-82); anonymous PL/SQL blocks need it for
    // dbms_sql.return_result (ORA-29481 otherwise)
    let mut exec_flags = if parse_only {
        0
    } else {
        TNS_EXEC_FLAGS_IMPLICIT_RESULTSET
    };
    if exec_options.arraydmlrowcounts {
        exec_flags |= TNS_EXEC_FLAGS_DML_ROWCOUNTS;
    }
    // scrollable cursors keep the result set open across fetches and avoid the
    // server cancelling on end-of-fetch (reference execute.pyx:85-87)
    if exec_options.scrollable && !parse_only {
        exec_flags |= TNS_EXEC_FLAGS_SCROLLABLE;
        exec_flags |= TNS_EXEC_FLAGS_NO_CANCEL_ON_EOF;
    }
    writer.write_ub4(options);
    writer.write_ub4(exec_options.cursor_id);
    if needs_parse {
        writer.write_u8(1); // pointer (cursor id)
        writer.write_ub4(sql_len);
    } else {
        writer.write_u8(0); // pointer (cursor id)
        writer.write_ub4(0);
    }
    writer.write_u8(1);
    writer.write_ub4(13);
    writer.write_u8(0);
    writer.write_u8(0);
    writer.write_ub4(0);
    writer.write_ub4(num_iters);
    writer.write_ub4(TNS_MAX_LONG_LENGTH);
    if bind_count == 0 {
        writer.write_u8(0);
        writer.write_ub4(0);
    } else {
        writer.write_u8(1);
        writer.write_ub4(bind_count);
    }
    // CQN registration id (registerquery) split lsb/msb across the al8i4 slots
    // (reference execute.pyx:116-119,156,163). Zero for ordinary executes.
    let registration_id_lsb = (exec_options.registration_id & 0xffff_ffff) as u32;
    let registration_id_msb = ((exec_options.registration_id >> 32) & 0xffff_ffff) as u32;
    writer.write_u8(0);
    writer.write_u8(0);
    writer.write_u8(0);
    writer.write_u8(0);
    writer.write_u8(0);
    writer.write_u8(0);
    writer.write_ub4(0);
    writer.write_ub4(registration_id_lsb); // registration id (lsb)
    writer.write_u8(0); // pointer (al8objlist)
    writer.write_u8(1); // pointer (al8objlen)
    writer.write_u8(0); // pointer (al8blv)
    writer.write_ub4(0); // al8blvl
    writer.write_u8(0); // pointer (al8dnam)
    writer.write_ub4(0); // al8dnaml
    writer.write_ub4(registration_id_msb); // registration id (msb)
    if exec_options.arraydmlrowcounts {
        writer.write_u8(1); // pointer (al8pidmlrc)
        writer.write_ub4(exec_count); // al8pidmlrcbl
        writer.write_u8(1); // pointer (al8pidmlrcl)
    } else {
        writer.write_u8(0); // pointer (al8pidmlrc)
        writer.write_ub4(0); // al8pidmlrcbl
        writer.write_u8(0); // pointer (al8pidmlrcl)
    }
    // The al8sqlsig block (SQL signature + SQL ID pointers) is gated on the
    // negotiated field version >= 12.2, and the chunk-ids block on >= 12.2 ext1
    // (reference messages/execute.pyx:172-180). A pre-12.2 server (ttc field
    // version 7, Oracle 12.1 — still above our accept floor of 315) never reads
    // these fields, so writing them unconditionally shifts every following byte
    // and corrupts the EXECUTE. Our live matrix floor is 18c (field version 11),
    // so both branches always fired there and the miss stayed invisible.
    if version_gates::writes_al8sqlsig(ttc_field_version) {
        writer.write_u8(0); // pointer (al8sqlsig)
        writer.write_ub4(0); // SQL signature length
        writer.write_u8(0); // pointer (SQL ID)
        writer.write_ub4(0); // allocated size of SQL ID
        writer.write_u8(0); // pointer (length of SQL ID)
        if version_gates::writes_execute_chunk_ids(ttc_field_version) {
            writer.write_u8(0); // pointer (chunk ids)
            writer.write_ub4(0); // number of chunk ids
        }
    }

    if needs_parse {
        writer.write_bytes_with_length(sql_bytes)?;
        writer.write_ub4(1); // al8i4[0] parse
    } else {
        writer.write_ub4(0); // al8i4[0] parse
    }
    writer.write_ub4(exec_count);
    writer.write_ub4(0);
    writer.write_ub4(0);
    writer.write_ub4(0);
    writer.write_ub4(0);
    writer.write_ub4(0);
    writer.write_ub4(query_flag); // al8i4[7] is query
    writer.write_ub4(0); // al8i4[8]
    writer.write_ub4(exec_flags); // al8i4[9] execute flags
    writer.write_ub4(exec_options.fetch_orientation); // al8i4[10] fetch orientation
    writer.write_ub4(exec_options.fetch_pos); // al8i4[11] fetch pos
    writer.write_ub4(0); // al8i4[12]
                         // a scroll request carries no bind parameters (reference suppresses the
                         // BIND option and never writes bind params for scroll_operation)
    if !bind_rows.is_empty() && !scroll_operation {
        write_bind_params(
            &mut writer,
            bind_rows,
            is_plsql,
            exec_options.max_string_size,
            exec_options.db_time_zone,
            ttc_field_version,
        )?;
    }
    Ok(writer.into_bytes())
}

pub(crate) fn write_bind_params(
    writer: &mut TtcWriter,
    bind_rows: &[Vec<BindValue>],
    is_plsql: bool,
    max_string_size: u32,
    db_time_zone: DbTimeZone,
    ttc_field_version: u8,
) -> Result<()> {
    let Some(first_row) = bind_rows.first() else {
        return Ok(());
    };
    let mut bind_metadata = Vec::with_capacity(first_row.len());
    for index in 0..first_row.len() {
        bind_metadata.push(write_bind_metadata_for_rows(
            writer,
            bind_rows,
            index,
            ttc_field_version,
        )?);
    }
    for row in bind_rows {
        if !is_plsql && row.iter().all(BindValue::is_output_only) {
            continue;
        }
        writer.write_u8(TNS_MSG_TYPE_ROW_DATA);
        for index in bind_row_value_order(row, &bind_metadata, is_plsql, max_string_size) {
            let value = &row[index];
            let (_ora_type_num, csfrm, _buffer_size) = bind_metadata
                .get(index)
                .copied()
                .unwrap_or((ORA_TYPE_NUM_VARCHAR, CS_FORM_IMPLICIT, 1));
            write_bind_value(writer, value, csfrm, db_time_zone)?;
        }
    }
    Ok(())
}

pub(crate) fn bind_row_value_order(
    row: &[BindValue],
    bind_metadata: &[(u8, u8, u32)],
    is_plsql: bool,
    max_string_size: u32,
) -> Vec<usize> {
    let mut non_long = Vec::with_capacity(row.len());
    let mut long = Vec::new();
    for (index, value) in row.iter().enumerate() {
        if !is_plsql && value.is_output_only() {
            continue;
        }
        // non-LONG values are written first followed by any LONG values; a
        // value is "long" when its buffer size exceeds the maximum string
        // size (reference messages/base.pyx:1529-1565 keys this off
        // `metadata.buffer_size > buf._caps.max_string_size`)
        if !is_plsql
            && bind_metadata
                .get(index)
                .is_some_and(|(ora_type_num, _, buffer_size)| {
                    matches!(*ora_type_num, ORA_TYPE_NUM_LONG | ORA_TYPE_NUM_LONG_RAW)
                        || *buffer_size > max_string_size
                })
        {
            long.push(index);
        } else {
            non_long.push(index);
        }
    }
    non_long.extend(long);
    non_long
}

pub(crate) fn write_bind_metadata_for_rows(
    writer: &mut TtcWriter,
    bind_rows: &[Vec<BindValue>],
    index: usize,
    ttc_field_version: u8,
) -> Result<(u8, u8, u32)> {
    let Some(first_row) = bind_rows.first() else {
        return Ok((ORA_TYPE_NUM_VARCHAR, CS_FORM_IMPLICIT, 1));
    };
    let Some(first_value) = first_row.get(index) else {
        return Ok((ORA_TYPE_NUM_VARCHAR, CS_FORM_IMPLICIT, 1));
    };
    let mut metadata_value = first_value;
    let (mut ora_type_num, mut csfrm, mut buffer_size) = bind_metadata(first_value);
    let mut needs_type_inference = matches!(first_value, BindValue::Null);
    for row in bind_rows.iter().skip(1) {
        let Some(value) = row.get(index) else {
            continue;
        };
        if needs_type_inference {
            if matches!(value, BindValue::Null) {
                continue;
            }
            metadata_value = value;
            (ora_type_num, csfrm, buffer_size) = bind_metadata(value);
            needs_type_inference = false;
            continue;
        }
        let (row_ora_type_num, row_csfrm, row_buffer_size) = bind_metadata(value);
        if row_csfrm == csfrm && bind_metadata_types_are_compatible(ora_type_num, row_ora_type_num)
        {
            ora_type_num = promoted_bind_metadata_type(ora_type_num, row_ora_type_num);
            buffer_size = buffer_size.max(row_buffer_size);
        }
    }
    write_bind_metadata_with_type(
        writer,
        metadata_value,
        ora_type_num,
        csfrm,
        buffer_size,
        ttc_field_version,
    )?;
    Ok((ora_type_num, csfrm, buffer_size))
}

pub(crate) fn bind_metadata_types_are_compatible(left: u8, right: u8) -> bool {
    left == right
        || (matches!(
            left,
            ORA_TYPE_NUM_CHAR | ORA_TYPE_NUM_VARCHAR | ORA_TYPE_NUM_LONG
        ) && matches!(
            right,
            ORA_TYPE_NUM_CHAR | ORA_TYPE_NUM_VARCHAR | ORA_TYPE_NUM_LONG
        ))
        || (matches!(left, ORA_TYPE_NUM_RAW | ORA_TYPE_NUM_LONG_RAW)
            && matches!(right, ORA_TYPE_NUM_RAW | ORA_TYPE_NUM_LONG_RAW))
}

pub(crate) fn promoted_bind_metadata_type(left: u8, right: u8) -> u8 {
    if matches!(left, ORA_TYPE_NUM_LONG | ORA_TYPE_NUM_LONG_RAW) {
        left
    } else if matches!(right, ORA_TYPE_NUM_LONG | ORA_TYPE_NUM_LONG_RAW) {
        right
    } else {
        left
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn find_subslice(haystack: &[u8], needle: &[u8], label: &str) -> usize {
        haystack
            .windows(needle.len())
            .position(|window| window == needle)
            .unwrap_or_else(|| panic!("{label} not found in execute payload"))
    }

    fn execute_payload_for_version(field_version: u8) -> Vec<u8> {
        build_execute_payload_with_bind_rows_and_options_with_seq(
            "select 1 from dual",
            0,
            7,
            true,
            &[],
            ExecuteOptions::default(),
            field_version,
        )
        .expect("execute payload")
    }

    #[test]
    fn ltz_binds_are_sent_in_the_database_time_zone() {
        let row = vec![BindValue::Timestamp {
            ora_type_num: ORA_TYPE_NUM_TIMESTAMP_LTZ,
            year: 2026,
            month: 6,
            day: 1,
            hour: 20,
            minute: 0,
            second: 7,
            nanosecond: 500_000_000,
        }];
        let build = |db_time_zone| {
            build_execute_payload_with_bind_rows_and_options_with_seq(
                "begin p(:1); end;",
                0,
                7,
                false,
                std::slice::from_ref(&row),
                ExecuteOptions::default().with_db_time_zone(db_time_zone),
                TNS_CCAP_FIELD_VERSION_23_1,
            )
        };
        for (offset_minutes, day, hour, minute) in
            [(0, 1, 20, 0), (345, 2, 1, 45), (-210, 1, 16, 30)]
        {
            let payload = build(DbTimeZone::Fixed { offset_minutes }).expect("payload");
            let wire = encode_oracle_timestamp(2026, 6, day, hour, minute, 7, 500_000_000)
                .expect("wire value");
            find_subslice(&payload, &wire, "bind value in the database time zone");
        }
        assert!(matches!(
            build(DbTimeZone::NamedRegion(None)),
            Err(ProtocolError::NamedDbTimeZone { region: "unknown" })
        ));
    }

    // Reference messages/execute.pyx:172-180 gates the al8sqlsig block on
    // ttc field version >= 12.2 and the chunk-ids block on >= 12.2 ext1. A
    // pre-12.2 server (field version 7, Oracle 12.1) must not receive those
    // bytes; writing them unconditionally shifts the SQL text and following
    // al8i4 slots (the classic missing-version-gate corruption).
    #[test]
    fn execute_gates_al8sqlsig_and_chunk_ids_on_field_version() {
        let v7 = execute_payload_for_version(TNS_CCAP_FIELD_VERSION_12_2 - 1); // 12.1
        let v8 = execute_payload_for_version(TNS_CCAP_FIELD_VERSION_12_2); // 12.2
        let v9 = execute_payload_for_version(TNS_CCAP_FIELD_VERSION_12_2_EXT1); // 12.2 ext1
        let v17 = execute_payload_for_version(TNS_CCAP_FIELD_VERSION_23_1); // 23.1 (< token gate)

        // al8sqlsig block = u8 + ub4(0) + u8 + ub4(0) + u8 = 5 bytes.
        assert_eq!(
            v8.len() - v7.len(),
            5,
            "the al8sqlsig block appears only at field version >= 12.2"
        );
        // chunk-ids block = u8 + ub4(0) = 2 bytes.
        assert_eq!(
            v9.len() - v8.len(),
            2,
            "the chunk-ids block appears only at field version >= 12.2 ext1"
        );
        // Nothing else on the EXECUTE write path changes between 12.2 ext1 and
        // 23.1 (the next write gate, the ub8 pipeline token, is at 23.1 ext1),
        // so the al8sqlsig/chunk-ids blocks are the only version-dependent bytes
        // in this band — the fix is inert for every 12.2 ext1+ server.
        assert_eq!(
            v9, v17,
            "field versions in [12.2 ext1, 23.1) produce identical EXECUTE bytes"
        );
    }

    // Reference messages/base.pyx:1429 gates the per-column oaccolid ub4 on
    // field version >= 12.2. The symmetric describe read (fetch.rs) already
    // gated it; the bind write side had not.
    #[test]
    fn bind_column_metadata_gates_oaccolid_on_field_version() {
        let row = vec![BindValue::Text("x".to_string())];
        let build = |field_version: u8| {
            build_execute_payload_with_bind_rows_and_options_with_seq(
                "insert into t values (:1)",
                1,
                7,
                false,
                std::slice::from_ref(&row),
                ExecuteOptions::default(),
                field_version,
            )
            .expect("execute payload")
        };
        let v7 = build(TNS_CCAP_FIELD_VERSION_12_2 - 1);
        let v8 = build(TNS_CCAP_FIELD_VERSION_12_2);
        // One bind column: the al8sqlsig block (5) + oaccolid (1) = 6 extra
        // bytes at 12.2 vs 12.1 (chunk-ids still absent at exactly 12.2).
        assert_eq!(
            v8.len() - v7.len(),
            6,
            "12.2 adds the al8sqlsig block (5) and one per-column oaccolid (1)"
        );
    }

    #[test]
    fn register_query_execute_payload_splits_registration_id() {
        let registration_id = 0x1122_3344_5566_7788_u64;
        let payload = build_execute_payload_with_bind_rows_and_options_with_seq(
            "select * from rust_register_query_t",
            0,
            7,
            true,
            &[],
            ExecuteOptions {
                registration_id,
                ..ExecuteOptions::default()
            },
            ClientCapabilities::default().ttc_field_version,
        )
        .expect("execute payload");

        let lsb = [0x55, 0x66, 0x77, 0x88];
        let msb = [0x11, 0x22, 0x33, 0x44];
        let lsb_pos = payload
            .windows(lsb.len())
            .position(|window| window == lsb)
            .expect("registration id lsb is encoded");
        let msb_pos = payload
            .windows(msb.len())
            .position(|window| window == msb)
            .expect("registration id msb is encoded");

        assert!(
            lsb_pos < msb_pos,
            "execute payload writes registration id lsb before msb"
        );
    }

    #[test]
    fn long_bind_split_uses_negotiated_max_string_size() {
        let row = vec![
            BindValue::Raw(vec![b'A'; 3_999]),
            BindValue::Raw(vec![b'B'; 4_001]),
            BindValue::Raw(vec![b'C'; 32_767]),
            BindValue::Text("ZMARK".to_string()),
        ];
        let metadata = row.iter().map(bind_metadata).collect::<Vec<_>>();

        assert_eq!(
            bind_row_value_order(&row, &metadata, false, 4_000),
            vec![0, 3, 1, 2],
            "STANDARD max_string_size=4000 writes >4000-byte binds in the long section"
        );
        assert_eq!(
            bind_row_value_order(&row, &metadata, false, 32_767),
            vec![0, 1, 2, 3],
            "32K-capable connections keep <=32767-byte binds in ordinary order"
        );
        assert_eq!(
            bind_row_value_order(&row, &metadata, true, 4_000),
            vec![0, 1, 2, 3],
            "PL/SQL bind order is unchanged"
        );

        let standard = build_execute_payload_with_bind_rows_and_options_with_seq(
            "insert into t values (:1, :2, :3, :4)",
            1,
            7,
            false,
            std::slice::from_ref(&row),
            ExecuteOptions::default().with_max_string_size(4_000),
            ClientCapabilities::default().ttc_field_version,
        )
        .expect("STANDARD execute payload");
        let standard_a = find_subslice(&standard, &[b'A'; 32], "STANDARD A value");
        let standard_b = find_subslice(&standard, &[b'B'; 32], "STANDARD B value");
        let standard_c = find_subslice(&standard, &[b'C'; 32], "STANDARD C value");
        let standard_z = find_subslice(&standard, b"ZMARK", "STANDARD raw marker");
        assert!(
            standard_a < standard_z && standard_z < standard_b && standard_b < standard_c,
            "STANDARD payload must write non-long values before >4000-byte long values"
        );

        let extended = build_execute_payload_with_bind_rows_and_options_with_seq(
            "insert into t values (:1, :2, :3, :4)",
            1,
            8,
            false,
            &[row],
            ExecuteOptions::default().with_max_string_size(32_767),
            ClientCapabilities::default().ttc_field_version,
        )
        .expect("32K execute payload");
        let extended_a = find_subslice(&extended, &[b'A'; 32], "32K A value");
        let extended_b = find_subslice(&extended, &[b'B'; 32], "32K B value");
        let extended_c = find_subslice(&extended, &[b'C'; 32], "32K C value");
        let extended_z = find_subslice(&extended, b"ZMARK", "32K raw marker");
        assert!(
            extended_a < extended_b && extended_b < extended_c && extended_c < extended_z,
            "32K payload must keep <=32767-byte values in bind order"
        );
    }
}
