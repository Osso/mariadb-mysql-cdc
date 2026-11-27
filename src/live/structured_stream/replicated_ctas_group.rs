use super::*;

const EVENT_HEADER_BYTES: u32 = 19;
const STATEMENT_END: u16 = 1;

#[derive(Debug)]
pub(super) struct ReplicatedCreateGroup {
    pub(super) annotation: Option<(
        EventHeader,
        mysql_cdc::events::rows_query_event::RowsQueryEvent,
    )>,
    pub(super) table_map_header: EventHeader,
    pub(super) table_map: MysqlCdcTableMapEvent,
    pub(super) writes: Vec<(
        EventHeader,
        mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent,
    )>,
    pub(super) xid_header: EventHeader,
    pub(super) xid_event: mysql_cdc::events::xid_event::XidEvent,
    pub(super) xid_end: u32,
    pub(super) annotation_bytes: u32,
    pub(super) has_primary_key: bool,
}

#[cfg(test)]
pub(super) fn parse_replicated_create_group(
    ddl: &DdlEvent,
    events: Vec<(EventHeader, BinlogEvent)>,
) -> Result<ReplicatedCreateGroup, String> {
    parse_replicated_create_group_with_mode(ddl, &[], events)
}

pub(super) fn parse_replicated_create_group_with_mode(
    ddl: &DdlEvent,
    status_variables: &[u8],
    events: Vec<(EventHeader, BinlogEvent)>,
) -> Result<ReplicatedCreateGroup, String> {
    let mode = super::super::query_charset_context::SourceSqlMode(
        super::super::query_charset_context::decode_query_charset_context(status_variables)
            .map_err(|error| error.to_string())?
            .sql_mode,
    );
    let create_table =
        super::super::ddl_semantics::parse_replicated_ctas_operation_with_mode(&ddl.raw_sql, mode)?
            .create_table_ast
            .ok_or_else(|| "CTAS group lacks a modeled CREATE TABLE AST".to_string())?;
    let has_primary_key = !create_table.primary_key.is_empty();
    let table_name = create_table.name;
    let table_charset = create_table.character_set.or_else(|| {
        create_table
            .collation
            .as_deref()
            .and_then(charset_from_collation)
    });
    let columns = create_table
        .columns
        .iter()
        .map(|column| CtasColumnDefinition {
            name: column.name.clone(),
            sql_type: column.column_type.clone(),
            nullable: column.nullable,
            charset: column
                .character_set
                .clone()
                .or_else(|| column.collation.as_deref().and_then(charset_from_collation))
                .or_else(|| table_charset.clone()),
        })
        .collect::<Vec<_>>();
    if columns.is_empty() {
        return Err("CTAS CREATE definition has no columns".into());
    }
    let mut events = events.into_iter().peekable();
    let annotation = take_ctas_annotation(&mut events, ddl, &table_name)?;
    let (table_map_header, table_map) =
        take_ctas_table_map(&mut events, ddl, &table_name, &columns)?;
    let (writes, xid_header, xid_event) = take_ctas_writes_and_xid(&mut events, ddl, &table_map)?;
    let visible_annotation_bytes = annotation
        .as_ref()
        .map_or(0, |(header, _)| header.event_length);
    let annotation_bytes = infer_ctas_annotation_bytes(
        ddl.event_end_position,
        visible_annotation_bytes,
        &table_map_header,
        &writes,
        &xid_header,
    )?;
    let xid_end = xid_header.next_event_position;
    validate_group_end_positions(
        ddl.event_end_position,
        u64::from(annotation_bytes),
        &table_map_header,
        &writes,
        &xid_header,
    )?;
    Ok(ReplicatedCreateGroup {
        annotation,
        table_map_header,
        table_map,
        writes,
        xid_header,
        xid_event,
        xid_end,
        annotation_bytes,
        has_primary_key,
    })
}

type GroupEventIterator = std::iter::Peekable<std::vec::IntoIter<(EventHeader, BinlogEvent)>>;
type GroupWrite = (
    EventHeader,
    mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent,
);

struct CtasColumnDefinition {
    name: String,
    sql_type: String,
    nullable: bool,
    charset: Option<String>,
}

fn take_ctas_annotation(
    events: &mut GroupEventIterator,
    ddl: &DdlEvent,
    table_name: &str,
) -> Result<
    Option<(
        EventHeader,
        mysql_cdc::events::rows_query_event::RowsQueryEvent,
    )>,
    String,
> {
    if !events
        .peek()
        .is_some_and(|(_, event)| matches!(event, BinlogEvent::RowsQueryEvent(_)))
    {
        return Ok(None);
    }
    let (header, event) = events.next().expect("peeked row annotation");
    validate_group_header(&header, ddl)?;
    let BinlogEvent::RowsQueryEvent(annotation) = event else {
        unreachable!("peeked row annotation")
    };
    validate_ctas_annotation(&annotation.query, table_name)?;
    let expected_end = ddl
        .event_end_position
        .checked_add(u64::from(header.event_length))
        .ok_or_else(|| "CTAS annotation position overflow".to_string())?;
    if header.next_event_position != 0 && u64::from(header.next_event_position) != expected_end {
        return Err("CTAS annotation boundary is not contiguous with its Query".into());
    }
    Ok(Some((header, annotation)))
}

fn take_ctas_table_map(
    events: &mut GroupEventIterator,
    ddl: &DdlEvent,
    table_name: &str,
    columns: &[CtasColumnDefinition],
) -> Result<(EventHeader, MysqlCdcTableMapEvent), String> {
    let (header, event) = events
        .next()
        .ok_or_else(|| "CTAS group ended before its table map".to_string())?;
    validate_group_header(&header, ddl)?;
    let BinlogEvent::TableMapEvent(table_map) = event else {
        return Err("CTAS group expected one table map".into());
    };
    if table_map.database_name != ddl.schema_name || table_map.table_name != table_name {
        return Err("CTAS table map does not match the created table".into());
    }
    if table_map.column_types.len() != columns.len()
        || table_map.column_metadata.len() != columns.len()
        || table_map.null_bitmap.len() != columns.len()
    {
        return Err("CTAS table map column count differs from the CREATE definition".into());
    }
    for (((column, code), metadata), accepts_null) in columns
        .iter()
        .zip(&table_map.column_types)
        .zip(&table_map.column_metadata)
        .zip(&table_map.null_bitmap)
    {
        if !source_type_matches_binlog_type(&column.sql_type, *code)
            || !table_map_metadata_matches_column(column, *code, *metadata)?
            || column.nullable != *accepts_null
        {
            return Err(format!(
                "CTAS table map does not match CREATE column {}",
                column.name
            ));
        }
    }
    Ok((header, table_map))
}

fn source_type_matches_binlog_type(column_type: &str, code: u8) -> bool {
    const TYPE_CODES: &[(&[&str], &[u8])] = &[
        (&["bool", "boolean", "tinyint"], &[1]),
        (&["smallint"], &[2]),
        (&["mediumint"], &[9]),
        (&["int", "integer"], &[3]),
        (&["bigint"], &[8]),
        (&["decimal", "numeric"], &[0, 246]),
        (&["float"], &[4]),
        (&["double"], &[5]),
        (&["char"], &[254]),
        (&["varchar"], &[15, 253]),
        (&["binary"], &[253, 254]),
        (&["varbinary"], &[15, 253]),
        (
            &[
                "tinytext",
                "text",
                "mediumtext",
                "longtext",
                "tinyblob",
                "blob",
                "mediumblob",
                "longblob",
            ],
            &[249, 250, 251, 252, 253, 254],
        ),
        (&["date"], &[10, 14]),
        (&["time"], &[11, 19]),
        (&["datetime"], &[12, 18]),
        (&["timestamp"], &[7, 17]),
        (&["year"], &[13]),
        (&["enum"], &[247]),
        (&["set"], &[248]),
        (&["json"], &[245, 249, 250, 251, 252, 253, 254]),
    ];
    let source_type = column_type
        .split(['(', ' '])
        .next()
        .unwrap_or(column_type)
        .to_ascii_lowercase();
    TYPE_CODES
        .iter()
        .any(|(names, codes)| names.contains(&source_type.as_str()) && codes.contains(&code))
}

fn table_map_metadata_matches_column(
    column: &CtasColumnDefinition,
    code: u8,
    metadata: u16,
) -> Result<bool, String> {
    let source_type = base_column_type(&column.sql_type).to_ascii_lowercase();
    match source_type.as_str() {
        "char" | "varchar" => {
            let expected = expected_character_width(column)?;
            Ok(string_table_map_width(code, metadata) == Some(expected))
        }
        "binary" | "varbinary" => {
            let expected = declared_type_length(&column.sql_type)?;
            Ok(string_table_map_width(code, metadata) == Some(expected))
        }
        "tinytext" | "tinyblob" => Ok(code == 249 && metadata == 1),
        "text" | "blob" => Ok(code == 252 && metadata == 2),
        "mediumtext" | "mediumblob" => Ok(code == 250 && metadata == 3),
        "longtext" | "longblob" => Ok(code == 251 && metadata == 4),
        _ => Ok(table_map_metadata_is_valid(code, metadata)),
    }
}

fn expected_character_width(column: &CtasColumnDefinition) -> Result<u32, String> {
    let length = declared_type_length(&column.sql_type)?;
    let charset = column.charset.as_deref().ok_or_else(|| {
        format!(
            "CTAS CREATE column {} lacks explicit charset evidence",
            column.name
        )
    })?;
    let bytes_per_character = charset_max_bytes(charset).ok_or_else(|| {
        format!(
            "CTAS CREATE column {} uses an unmodeled charset",
            column.name
        )
    })?;
    length
        .checked_mul(bytes_per_character)
        .ok_or_else(|| "CTAS declared character width overflow".to_string())
}

fn string_table_map_width(code: u8, metadata: u16) -> Option<u32> {
    match code {
        15 | 253 => Some(u32::from(metadata)),
        254 => Some(u32::from(string_column_length(metadata))),
        _ => None,
    }
}

fn base_column_type(column_type: &str) -> &str {
    column_type.split(['(', ' ']).next().unwrap_or(column_type)
}

fn declared_type_length(column_type: &str) -> Result<u32, String> {
    let Some(parameters) = column_type
        .split_once('(')
        .and_then(|(_, suffix)| suffix.split_once(')'))
        .map(|(parameters, _)| parameters)
    else {
        return if column_type.to_ascii_lowercase().starts_with("char ")
            || column_type.eq_ignore_ascii_case("char")
            || column_type.eq_ignore_ascii_case("binary")
        {
            Ok(1)
        } else {
            Err("CTAS variable-width column lacks a declared length".into())
        };
    };
    parameters
        .split(',')
        .next()
        .unwrap_or_default()
        .trim()
        .parse::<u32>()
        .map_err(|_| "CTAS column length is not a canonical integer".into())
}

fn charset_from_collation(collation: &str) -> Option<String> {
    Some(collation.split('_').next()?.to_ascii_lowercase())
}

fn charset_max_bytes(charset: &str) -> Option<u32> {
    match charset.to_ascii_lowercase().as_str() {
        "ascii" | "latin1" | "binary" => Some(1),
        "ucs2" => Some(2),
        "utf8" | "utf8mb3" => Some(3),
        "utf8mb4" | "utf16" | "utf16le" | "utf32" => Some(4),
        _ => None,
    }
}

fn string_column_length(metadata: u16) -> u16 {
    if metadata < 256 {
        return metadata;
    }
    let encoded_type = (metadata >> 8) as u8;
    let encoded_length = metadata & 0xff;
    if encoded_type & 0x30 == 0x30 {
        return encoded_length;
    }
    encoded_length | ((u16::from(encoded_type & 0x30) ^ 0x30) << 4)
}

fn table_map_metadata_is_valid(code: u8, metadata: u16) -> bool {
    match code {
        0 | 1 | 2 | 3 | 6 | 7 | 8 | 9 | 10 | 11 | 12 | 13 | 14 => metadata == 0,
        4 | 5 => metadata <= 31,
        15 | 253 | 254 => metadata > 0,
        16 => (1..=64).contains(&metadata),
        17..=19 => metadata <= 6,
        245 | 249..=252 | 255 => (1..=4).contains(&metadata),
        246 => {
            let precision = metadata & 0xff;
            let scale = metadata >> 8;
            precision > 0 && scale <= precision
        }
        247 | 248 => matches!(metadata, 1 | 2),
        _ => false,
    }
}

fn row_value_matches_binlog_type(
    value: &Option<mysql_cdc::events::row_events::mysql_value::MySqlValue>,
    code: u8,
) -> bool {
    use mysql_cdc::events::row_events::mysql_value::MySqlValue;
    let Some(value) = value else {
        return true;
    };
    matches!(
        (code, value),
        (1, MySqlValue::TinyInt(_))
            | (2, MySqlValue::SmallInt(_))
            | (3, MySqlValue::Int(_))
            | (4, MySqlValue::Float(_))
            | (5, MySqlValue::Double(_))
            | (7 | 17, MySqlValue::Timestamp(_))
            | (8, MySqlValue::BigInt(_))
            | (9, MySqlValue::MediumInt(_))
            | (10 | 14, MySqlValue::Date(_))
            | (11 | 19, MySqlValue::Time(_))
            | (12 | 18, MySqlValue::DateTime(_))
            | (13, MySqlValue::Year(_))
            | (15 | 253 | 254, MySqlValue::String(_))
            | (16, MySqlValue::Bit(_))
            | (0 | 246, MySqlValue::Decimal(_))
            | (247, MySqlValue::Enum(_))
            | (248, MySqlValue::Set(_))
            | (
                245 | 249..=252 | 255,
                MySqlValue::Blob(_) | MySqlValue::String(_)
            )
    )
}

fn validate_ctas_write_event(
    write: &mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent,
    table_map: &MysqlCdcTableMapEvent,
    last_write: bool,
) -> Result<(), String> {
    let column_count = table_map.column_types.len();
    if write.table_id != table_map.table_id {
        return Err("CTAS write event references another table".into());
    }
    if write.columns_number != column_count
        || write.columns_present.len() != column_count
        || write.columns_present.iter().any(|present| !present)
    {
        return Err("CTAS write event has a partial column image".into());
    }
    if write.rows.is_empty() {
        return Err("CTAS write event contains no rows".into());
    }
    if write.flags & !STATEMENT_END != 0 || ((write.flags & STATEMENT_END != 0) != last_write) {
        return Err("CTAS write event has unsafe statement flags".into());
    }
    for row in &write.rows {
        if row.cells.len() != column_count {
            return Err("CTAS row cell count differs from its table map".into());
        }
        for (value, code) in row.cells.iter().zip(&table_map.column_types) {
            if !row_value_matches_binlog_type(value, *code) {
                return Err("CTAS row value type differs from its table map".into());
            }
        }
    }
    Ok(())
}

fn take_ctas_writes_and_xid(
    events: &mut GroupEventIterator,
    ddl: &DdlEvent,
    table_map: &MysqlCdcTableMapEvent,
) -> Result<
    (
        Vec<GroupWrite>,
        EventHeader,
        mysql_cdc::events::xid_event::XidEvent,
    ),
    String,
> {
    let mut writes = Vec::new();
    let (xid_header, xid_event) = loop {
        let (header, event) = events
            .next()
            .ok_or_else(|| "CTAS group ended before its XID".to_string())?;
        validate_group_header(&header, ddl)?;
        match event {
            BinlogEvent::WriteRowsEvent(write) => {
                let last_write = events
                    .peek()
                    .is_some_and(|(_, next)| matches!(next, BinlogEvent::XidEvent(_)));
                validate_ctas_write_event(&write, table_map, last_write)?;
                writes.push((header, write));
            }
            BinlogEvent::XidEvent(xid) => break (header, xid),
            _ => return Err("CTAS group contains an unsupported event".into()),
        }
    };
    if writes.is_empty() || events.next().is_some() {
        return Err("CTAS group must contain writes and end at its XID".into());
    }
    if xid_header.next_event_position == 0 {
        return Err("CTAS XID has no physical end position".into());
    }
    Ok((writes, xid_header, xid_event))
}

fn infer_ctas_annotation_bytes(
    query_end: u64,
    visible_annotation_bytes: u32,
    table_map_header: &EventHeader,
    writes: &[GroupWrite],
    xid_header: &EventHeader,
) -> Result<u32, String> {
    let visible_bytes = u64::from(table_map_header.event_length)
        .checked_add(
            writes
                .iter()
                .map(|(header, _)| u64::from(header.event_length))
                .sum::<u64>(),
        )
        .and_then(|length| length.checked_add(u64::from(xid_header.event_length)))
        .and_then(|length| length.checked_add(u64::from(visible_annotation_bytes)))
        .ok_or_else(|| "CTAS group event length overflow".to_string())?;
    let inferred_gap = u64::from(xid_header.next_event_position)
        .checked_sub(query_end)
        .and_then(|distance| distance.checked_sub(visible_bytes))
        .ok_or_else(|| "CTAS XID boundary precedes its event bytes".to_string())?;
    let annotation_bytes = if visible_annotation_bytes > 0 {
        if inferred_gap != 0 {
            return Err("visible CTAS annotation leaves an unexplained position gap".into());
        }
        visible_annotation_bytes
    } else {
        u32::try_from(inferred_gap)
            .map_err(|_| "CTAS annotation boundary is too large".to_string())?
    };
    if annotation_bytes > 0 && annotation_bytes < EVENT_HEADER_BYTES {
        return Err("CTAS annotation is shorter than an event header".into());
    }
    Ok(annotation_bytes)
}

fn validate_ctas_annotation(annotation: &str, table_name: &str) -> Result<(), String> {
    // The annotation is the client's statement text, so it can start with `--` comment lines.
    let statement = annotation
        .lines()
        .skip_while(|line| line.trim().is_empty() || line.trim_start().starts_with("-- "))
        .collect::<Vec<_>>()
        .join("\n");
    let mut tokens = statement.split_whitespace();
    let is_create_table = tokens
        .next()
        .is_some_and(|token| token.eq_ignore_ascii_case("CREATE"))
        && tokens
            .next()
            .is_some_and(|token| token.eq_ignore_ascii_case("TABLE"));
    let destination = tokens.next().unwrap_or_default();
    let destination = destination
        .strip_prefix('`')
        .and_then(|name| name.strip_suffix('`'))
        .unwrap_or(destination);
    let is_same_destination = destination.eq_ignore_ascii_case(table_name);
    let is_as_select = tokens
        .next()
        .is_some_and(|token| token.eq_ignore_ascii_case("AS"))
        && tokens
            .next()
            .is_some_and(|token| token.eq_ignore_ascii_case("SELECT"));
    if is_create_table && is_same_destination && is_as_select {
        return Ok(());
    }
    Err("row annotation does not identify this CREATE TABLE AS SELECT".into())
}

fn validate_group_header(header: &EventHeader, ddl: &DdlEvent) -> Result<(), String> {
    if header.server_id != ddl.source_server_id
        || header.timestamp == 0
        || header.event_flags != 0
        || header.event_length < EVENT_HEADER_BYTES
    {
        return Err("CTAS group event has unsafe identity, flags, or length".into());
    }
    Ok(())
}

fn validate_group_end_positions(
    query_end: u64,
    annotation_bytes: u64,
    table_map: &EventHeader,
    writes: &[(
        EventHeader,
        mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent,
    )],
    xid: &EventHeader,
) -> Result<(), String> {
    let mut expected_end = query_end
        .checked_add(annotation_bytes)
        .ok_or_else(|| "CTAS group position overflow".to_string())?;
    for header in std::iter::once(table_map)
        .chain(writes.iter().map(|(header, _)| header))
        .chain(std::iter::once(xid))
    {
        expected_end = expected_end
            .checked_add(u64::from(header.event_length))
            .ok_or_else(|| "CTAS group position overflow".to_string())?;
        if header.next_event_position != 0 && u64::from(header.next_event_position) != expected_end
        {
            return Err("CTAS group event positions are not contiguous".into());
        }
    }
    if expected_end != u64::from(xid.next_event_position) {
        return Err("CTAS XID does not end the captured transaction group".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mysql_cdc::events::row_events::row_data::RowData;
    use mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent;
    use mysql_cdc::events::rows_query_event::RowsQueryEvent;
    use mysql_cdc::events::table_map_event::TableMapEvent;
    use mysql_cdc::events::xid_event::XidEvent;

    const SOURCE_SERVER: u32 = 3;
    const TABLE_ID: u64 = 1650;
    const QUERY_END: u64 = 241_148_243;
    const TABLE_MAP_START: u32 = 241_148_408;
    const TABLE_MAP_LENGTH: u32 = 30;
    const WRITE_LENGTH: u32 = 100;
    const XID_LENGTH: u32 = 19;
    const XID_END: u32 = TABLE_MAP_START + TABLE_MAP_LENGTH + WRITE_LENGTH + XID_LENGTH;
    const CREATE_SQL: &str = "CREATE TABLE `artists_total_projects_bak_20261127` (\n  `id` mediumint(8) unsigned NOT NULL DEFAULT 0,\n  `total_projects` mediumint(3) unsigned NOT NULL DEFAULT 0\n)";

    fn ddl_event() -> DdlEvent {
        DdlEvent {
            source_identity: "source#server-id=3".into(),
            source_server_id: SOURCE_SERVER,
            binlog_file: "mysqld-bin.003642".into(),
            event_start_position: 241_148_006,
            event_end_position: QUERY_END,
            schema_name: "globalcomix".into(),
            raw_sql: CREATE_SQL.into(),
        }
    }

    fn header(length: u32, end: u32) -> EventHeader {
        EventHeader {
            timestamp: 1,
            event_type: 0,
            server_id: SOURCE_SERVER,
            event_length: length,
            next_event_position: end,
            event_flags: 0,
        }
    }

    fn table_map(table: &str, table_id: u64) -> BinlogEvent {
        BinlogEvent::TableMapEvent(TableMapEvent {
            table_id,
            database_name: "globalcomix".into(),
            table_name: table.into(),
            column_types: vec![9, 9],
            column_metadata: vec![0, 0],
            null_bitmap: vec![false, false],
            table_metadata: None,
        })
    }

    fn write(table_id: u64) -> BinlogEvent {
        BinlogEvent::WriteRowsEvent(WriteRowsEvent {
            table_id,
            flags: 1,
            columns_number: 2,
            columns_present: vec![true, true],
            rows: vec![RowData::new(vec![
                Some(MySqlValue::MediumInt(1)),
                Some(MySqlValue::MediumInt(2)),
            ])],
        })
    }

    fn xid() -> BinlogEvent {
        BinlogEvent::XidEvent(XidEvent { xid: 3962173155 })
    }

    fn exact_group() -> Vec<(EventHeader, BinlogEvent)> {
        vec![
            (
                header(TABLE_MAP_LENGTH, TABLE_MAP_START + TABLE_MAP_LENGTH),
                table_map("artists_total_projects_bak_20261127", TABLE_ID),
            ),
            (
                header(
                    WRITE_LENGTH,
                    TABLE_MAP_START + TABLE_MAP_LENGTH + WRITE_LENGTH,
                ),
                write(TABLE_ID),
            ),
            (header(XID_LENGTH, XID_END), xid()),
        ]
    }

    #[test]
    fn parses_zero_ended_ctas_group_using_real_query_and_annotation_positions() {
        let parsed = parse_replicated_create_group(&ddl_event(), exact_group())
            .expect("valid replicated CTAS group");
        assert_eq!(parsed.table_map.table_id, TABLE_ID);
        assert_eq!(parsed.writes.len(), 1);
        assert_eq!(parsed.annotation_bytes, 165);
        assert_eq!(parsed.xid_end, XID_END);
        assert_eq!(parsed.xid_header.next_event_position, XID_END);
    }

    /// Prod wire shape at mysqld-bin.003642: every event inside the group is zero-ended; only the XID
    /// carries its physical end (241419023), and the Annotate_rows event is not sent.
    fn prod_wire_group(write_lengths: &[u32]) -> Vec<(EventHeader, BinlogEvent)> {
        let mut events = vec![(
            header(86, 0),
            table_map("artists_total_projects_bak_20261127", TABLE_ID),
        )];
        let mut end = 241_148_494u32;
        for _ in write_lengths {
            events.push((header(0, 0), write(TABLE_ID)));
        }
        for (index, length) in write_lengths.iter().enumerate() {
            events[index + 1].0.event_length = *length;
            end += length;
            let BinlogEvent::WriteRowsEvent(write) = &mut events[index + 1].1 else {
                unreachable!();
            };
            write.flags = u16::from(index + 1 == write_lengths.len());
        }
        events.push((header(31, end + 31), xid()));
        events
    }

    #[test]
    fn parses_prod_wire_group_with_zero_ended_inner_events() {
        let parsed =
            parse_replicated_create_group(&ddl_event(), prod_wire_group(&[8_209, 8_209, 254_080]))
                .expect("prod-shaped replicated CTAS group");
        assert_eq!(parsed.annotation_bytes, 165);
        assert_eq!(parsed.writes.len(), 3);
        assert_eq!(parsed.xid_end, 241_419_023);

        // The omitted annotation must still be at least one event header long.
        let mut short_gap = prod_wire_group(&[8_209, 8_209, 254_080]);
        short_gap.last_mut().unwrap().0.next_event_position = 241_148_243 + 10 + 86 + 270_498 + 31;
        assert!(parse_replicated_create_group(&ddl_event(), short_gap).is_err());

        let mut early_xid = prod_wire_group(&[8_209, 8_209, 254_080]);
        early_xid.last_mut().unwrap().0.next_event_position = 241_300_000;
        assert!(parse_replicated_create_group(&ddl_event(), early_xid).is_err());

        let mut flagged = prod_wire_group(&[8_209, 8_209, 254_080]);
        flagged[1].0.event_flags = 1;
        assert!(parse_replicated_create_group(&ddl_event(), flagged).is_err());
    }

    #[test]
    fn accepts_visible_prod_annotation_with_leading_comment() {
        let mut events = prod_wire_group(&[8_209, 8_209, 254_080]);
        events.insert(
            0,
            (
                header(165, 0),
                BinlogEvent::RowsQueryEvent(RowsQueryEvent {
                    query: "-- 1. Backup of the current counts (keeps the undo)\nCREATE TABLE artists_total_projects_bak_20261127 AS\nSELECT id, total_projects FROM artists".into(),
                }),
            ),
        );
        let parsed = parse_replicated_create_group(&ddl_event(), events)
            .expect("visible annotation with a leading comment");
        assert_eq!(parsed.annotation_bytes, 165);
    }

    fn visible_annotation_group() -> Vec<(EventHeader, BinlogEvent)> {
        let mut events = exact_group();
        events.insert(
            0,
            (
                header(165, TABLE_MAP_START),
                BinlogEvent::RowsQueryEvent(RowsQueryEvent {
                    query: "CREATE TABLE artists_total_projects_bak_20261127 AS SELECT id, total_projects FROM artists".into(),
                }),
            ),
        );
        events
    }

    #[test]
    fn rejects_empty_definitions_and_mismatched_table_map_or_row_types() {
        let mut empty_definition = ddl_event();
        empty_definition.raw_sql = "CREATE TABLE empty_ctas ()".into();
        assert!(parse_replicated_create_group(&empty_definition, exact_group()).is_err());

        let mut wrong_table_type = exact_group();
        let BinlogEvent::TableMapEvent(table_map) = &mut wrong_table_type[0].1 else {
            unreachable!();
        };
        table_map.column_types[0] = 3;
        assert!(parse_replicated_create_group(&ddl_event(), wrong_table_type).is_err());

        let mut wrong_metadata = exact_group();
        let BinlogEvent::TableMapEvent(table_map) = &mut wrong_metadata[0].1 else {
            unreachable!();
        };
        table_map.column_metadata[0] = 1;
        assert!(parse_replicated_create_group(&ddl_event(), wrong_metadata).is_err());

        let mut wrong_nullability = exact_group();
        let BinlogEvent::TableMapEvent(table_map) = &mut wrong_nullability[0].1 else {
            unreachable!();
        };
        table_map.null_bitmap[0] = true;
        assert!(parse_replicated_create_group(&ddl_event(), wrong_nullability).is_err());

        let mut wrong_row_type = exact_group();
        let BinlogEvent::WriteRowsEvent(write) = &mut wrong_row_type[1].1 else {
            unreachable!();
        };
        write.rows[0].cells[0] = Some(MySqlValue::String("1".into()));
        assert!(parse_replicated_create_group(&ddl_event(), wrong_row_type).is_err());
    }

    #[test]
    fn matches_varchar_metadata_to_explicit_charset_and_declared_length() {
        let mut ddl = ddl_event();
        ddl.raw_sql = "CREATE TABLE artists_total_projects_bak_20261127 (label VARCHAR(20) NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci".into();
        let mut events = exact_group();
        let BinlogEvent::TableMapEvent(table_map) = &mut events[0].1 else {
            unreachable!();
        };
        table_map.column_types = vec![15];
        table_map.column_metadata = vec![80];
        table_map.null_bitmap = vec![false];
        let BinlogEvent::WriteRowsEvent(write) = &mut events[1].1 else {
            unreachable!();
        };
        write.columns_number = 1;
        write.columns_present = vec![true];
        write.rows = vec![RowData::new(vec![Some(MySqlValue::String("x".into()))])];
        parse_replicated_create_group(&ddl, events)
            .expect("matching VARCHAR metadata and explicit charset");

        let mut mismatched_events = exact_group();
        let BinlogEvent::TableMapEvent(table_map) = &mut mismatched_events[0].1 else {
            unreachable!();
        };
        table_map.column_types = vec![15];
        table_map.column_metadata = vec![79];
        table_map.null_bitmap = vec![false];
        let BinlogEvent::WriteRowsEvent(write) = &mut mismatched_events[1].1 else {
            unreachable!();
        };
        write.columns_number = 1;
        write.columns_present = vec![true];
        write.rows = vec![RowData::new(vec![Some(MySqlValue::String("x".into()))])];
        assert!(parse_replicated_create_group(&ddl, mismatched_events).is_err());
    }

    #[test]
    fn validates_visible_annotation_identity_and_boundary() {
        let parsed = parse_replicated_create_group(&ddl_event(), visible_annotation_group())
            .expect("matching visible annotation");
        assert_eq!(parsed.annotation_bytes, 165);

        let mut events = visible_annotation_group();
        let BinlogEvent::RowsQueryEvent(annotation) = &mut events[0].1 else {
            unreachable!();
        };
        annotation.query = annotation
            .query
            .replace("artists_total_projects_bak_20261127", "other_table");
        assert!(parse_replicated_create_group(&ddl_event(), events).is_err());
    }

    #[test]
    fn rejects_extra_table_in_ctas_transaction_group() {
        let mut events = exact_group();
        events.insert(
            2,
            (
                header(30, TABLE_MAP_START + TABLE_MAP_LENGTH + 30),
                table_map("other_table", TABLE_ID + 1),
            ),
        );
        assert!(parse_replicated_create_group(&ddl_event(), events).is_err());
    }

    #[test]
    fn rejects_non_write_rows_and_bad_xid_boundary() {
        let mut non_write = exact_group();
        non_write[1].1 = BinlogEvent::UnknownEvent;
        assert!(parse_replicated_create_group(&ddl_event(), non_write).is_err());

        let mut bad_xid = exact_group();
        bad_xid[2].0.next_event_position -= 1;
        assert!(parse_replicated_create_group(&ddl_event(), bad_xid).is_err());
    }
}
