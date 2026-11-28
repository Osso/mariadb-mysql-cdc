use super::*;

pub(super) fn apply_table_map_event<E, R>(
    applier: &mut RowApplier<E>,
    schema_resolver: &R,
    state: &mut StructuredEventState,
    coordinate: &BinlogCoordinate,
    table_map: &MysqlCdcTableMapEvent,
) -> Result<EventPolicy, ApplyBinlogError>
where
    E: TargetExecutor,
    R: TableSchemaResolver,
{
    if !state.should_apply_schema(&table_map.database_name) {
        state.ignore_table_id(table_map.table_id);
        return Ok(EventPolicy::Ignore);
    }

    state.apply_table_id(table_map.table_id);
    // A table whose event shape cannot be mapped is ignored for as long as this table map stands,
    // so its row events are skipped instead of stopping the stream. A later full data sync supplies
    // those rows; the skip is logged per table map with both column counts.
    let Some(event) = map_table_map_event(coordinate, table_map, schema_resolver)? else {
        state.ignore_table_id(table_map.table_id);
        return Ok(EventPolicy::Ignore);
    };
    applier.apply_table_map(event);
    Ok(EventPolicy::ApplyTableMap)
}

pub(super) fn apply_write_rows_event<E>(
    applier: &mut RowApplier<E>,
    state: &StructuredEventState,
    coordinate: &BinlogCoordinate,
    rows: &mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent,
) -> Result<EventPolicy, ApplyBinlogError>
where
    E: TargetExecutor,
{
    apply_write_rows_with_ctas_policy(applier, state, coordinate, rows, false)
}

pub(super) fn apply_ctas_write_rows_event<E>(
    applier: &mut RowApplier<E>,
    state: &StructuredEventState,
    coordinate: &BinlogCoordinate,
    rows: &mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent,
) -> Result<EventPolicy, ApplyBinlogError>
where
    E: TargetExecutor,
{
    apply_write_rows_with_ctas_policy(applier, state, coordinate, rows, true)
}

fn apply_write_rows_with_ctas_policy<E>(
    applier: &mut RowApplier<E>,
    state: &StructuredEventState,
    coordinate: &BinlogCoordinate,
    rows: &mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent,
    allow_keyless: bool,
) -> Result<EventPolicy, ApplyBinlogError>
where
    E: TargetExecutor,
{
    if state.is_ignored_table_id(rows.table_id) {
        return Ok(EventPolicy::Ignore);
    }
    let table = row_event_table_map(applier, rows.table_id, coordinate)?;
    require_full_row_image(&rows.columns_present, &table, "write")?;
    let event = crate::row::WriteRowsEvent {
        coordinate: coordinate.clone(),
        table_id: rows.table_id,
        rows: map_row_data_list(&rows.rows, &table)?,
    };
    let result = if allow_keyless {
        applier.apply_ctas_write_rows(&event)
    } else {
        applier.apply_write_rows(&event)
    };
    result.map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
    Ok(EventPolicy::ApplyRows)
}

pub(super) fn apply_update_rows_event<E>(
    applier: &mut RowApplier<E>,
    state: &StructuredEventState,
    coordinate: &BinlogCoordinate,
    rows: &mysql_cdc::events::row_events::update_rows_event::UpdateRowsEvent,
) -> Result<EventPolicy, ApplyBinlogError>
where
    E: TargetExecutor,
{
    if state.is_ignored_table_id(rows.table_id) {
        return Ok(EventPolicy::Ignore);
    }
    let table = row_event_table_map(applier, rows.table_id, coordinate)?;
    require_full_row_image(&rows.columns_before_update, &table, "update before")?;
    require_full_row_image(&rows.columns_after_update, &table, "update after")?;
    let event = crate::row::UpdateRowsEvent {
        coordinate: coordinate.clone(),
        table_id: rows.table_id,
        rows: rows
            .rows
            .iter()
            .map(|row| map_update_row_data(row, &table))
            .collect::<Result<Vec<_>, _>>()?,
    };
    applier
        .apply_update_rows(&event)
        .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
    Ok(EventPolicy::ApplyRows)
}

pub(super) fn apply_delete_rows_event<E>(
    applier: &mut RowApplier<E>,
    state: &StructuredEventState,
    coordinate: &BinlogCoordinate,
    rows: &mysql_cdc::events::row_events::delete_rows_event::DeleteRowsEvent,
) -> Result<EventPolicy, ApplyBinlogError>
where
    E: TargetExecutor,
{
    if state.is_ignored_table_id(rows.table_id) {
        return Ok(EventPolicy::Ignore);
    }
    let table = row_event_table_map(applier, rows.table_id, coordinate)?;
    require_primary_key_row_image(&rows.columns_present, &table, "delete")?;
    let event = DeleteRowsEvent {
        coordinate: coordinate.clone(),
        table_id: rows.table_id,
        rows: rows
            .rows
            .iter()
            .map(|row| map_present_row_data(row, &rows.columns_present, &table))
            .collect::<Result<_, _>>()?,
    };
    applier
        .apply_delete_rows(&event)
        .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
    Ok(EventPolicy::ApplyRows)
}

pub(super) fn row_event_table_map<E>(
    applier: &RowApplier<E>,
    table_id: u64,
    coordinate: &BinlogCoordinate,
) -> Result<RowTableMap, ApplyBinlogError>
where
    E: TargetExecutor,
{
    applier.table_map(table_id).cloned().ok_or_else(|| {
        mapping_error(format!(
            "missing table map for table id {table_id} at {}:{}",
            coordinate.file, coordinate.position
        ))
    })
}

pub(super) fn map_update_row_data(
    row: &mysql_cdc::events::row_events::row_data::UpdateRowData,
    table: &RowTableMap,
) -> Result<RowUpdate, ApplyBinlogError> {
    Ok(RowUpdate {
        before: map_row_data(&row.before_update, table)?,
        after: map_row_data(&row.after_update, table)?,
    })
}

pub(super) fn map_row_data_list(
    rows: &[RowData],
    table: &RowTableMap,
) -> Result<Vec<RowImage>, ApplyBinlogError> {
    rows.iter().map(|row| map_row_data(row, table)).collect()
}

/// Maps only the columns the binlog image carries; a MINIMAL delete image holds just the key.
pub(super) fn map_present_row_data(
    row: &RowData,
    columns_present: &[bool],
    table: &RowTableMap,
) -> Result<RowImage, ApplyBinlogError> {
    let mut image = map_row_data(row, table)?;
    for (column, present) in table.columns.iter().zip(columns_present) {
        if !present {
            image.remove(column);
        }
    }
    Ok(image)
}

pub(super) fn map_row_data(
    row: &RowData,
    table: &RowTableMap,
) -> Result<RowImage, ApplyBinlogError> {
    if row.cells.len() != table.columns.len() {
        return Err(mapping_error(format!(
            "row has {} cells but table map has {} columns",
            row.cells.len(),
            table.columns.len()
        )));
    }

    table
        .columns
        .iter()
        .zip(&row.cells)
        .map(|(column, value)| {
            let signed = table.signed_columns.contains(column);
            mysql_value_to_target_value(value, signed, table.enum_columns.get(column))
                .map(|target_value| (column.clone(), target_value))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()
}
