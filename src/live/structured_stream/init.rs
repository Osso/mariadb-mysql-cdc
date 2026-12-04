use super::position_repair::{APPROVAL_ENV, reanchor_pending_position};
use super::source_only_create_group::{
    SOURCE_ONLY_CREATE_APPROVAL_ENV, finish_approved_source_only_group,
};
use super::zero_query_position::ZeroQueryPosition;
use super::*;
mod completion;
pub(super) use completion::*;

pub(crate) fn stream_remote_binlog(config: &ApplyBinlogConfig) -> Result<(), ApplyBinlogError> {
    verify_source_binlog_contract(config)?;
    let checkpoint_store = crate::stream_checkpoint::MySqlStreamCheckpointStore::new(
        config.target.clone(),
        config.checkpoint_table.clone(),
        &config.source_identity,
    );
    let checkpoint_name = crate::stream_checkpoint::stream_checkpoint_name(&config.source_identity);
    checkpoint_store
        .ensure()
        .map_err(ApplyBinlogError::Checkpoint)?;
    validate_startup_contract(config)?;
    stream_with_checkpoint_store(
        config,
        Some(&checkpoint_store),
        Some(config.checkpoint_table.as_str()),
        Some(checkpoint_name.as_str()),
    )
}

pub(super) fn validate_startup_contract(
    config: &ApplyBinlogConfig,
) -> Result<(), ApplyBinlogError> {
    let executor = crate::mysql_client::PersistentTargetExecutor::new(&config.target)
        .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
    executor
        .acquire_stream_lease(&format!("cdc-stream:{}", config.target.database))
        .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
    let ddl_replay_journal =
        MySqlDdlReplayJournal::new(&config.target, "cdc.ddl_replay_journal".to_string());
    ddl_replay_journal
        .ensure()
        .map_err(ApplyBinlogError::Statement)
}

pub(super) fn stream_with_checkpoint_store<C>(
    config: &ApplyBinlogConfig,
    checkpoint_store: Option<&C>,
    transaction_checkpoint_table: Option<&str>,
    transaction_checkpoint_name: Option<&str>,
) -> Result<(), ApplyBinlogError>
where
    C: StreamCheckpointStore,
{
    run_stream_reconnect_loop(
        config,
        checkpoint_store,
        |attempt_config| {
            stream_once(
                attempt_config,
                checkpoint_store,
                transaction_checkpoint_table,
                transaction_checkpoint_name,
            )
        },
        thread::sleep,
    )
}

pub(super) fn stream_once(
    config: &ApplyBinlogConfig,
    checkpoint_store: Option<&impl StreamCheckpointStore>,
    transaction_checkpoint_table: Option<&str>,
    transaction_checkpoint_name: Option<&str>,
) -> Result<(), ApplyBinlogError> {
    #[cfg(feature = "integration-failpoints")]
    super::super::configure_integration_failpoint(config.integration_failpoint);

    let mut runtime = StreamRuntime::initialize(config)?;
    let mut pending_event = None;
    loop {
        let result = match pending_event.take() {
            Some(result) => result,
            None => match runtime.event_receiver.recv() {
                Ok(result) => result,
                Err(_) => break,
            },
        };
        let (header, event, position) = match result {
            Ok(event) => event,
            Err(error) => {
                rollback_stream_transaction(&mut runtime)?;
                return Err(source_error(error));
            }
        };
        if runtime.last_event_was_gtid && is_source_create_query(config, &runtime.state, &event) {
            let checkpoint_context = StreamCheckpointContext {
                store: checkpoint_store,
                table: transaction_checkpoint_table,
                name: transaction_checkpoint_name,
            };
            if let Some(stop) = replay_ctas_group_candidate(
                config,
                &mut runtime,
                checkpoint_context,
                &header,
                &event,
                position,
                &mut pending_event,
            )? {
                runtime.last_event_was_gtid = false;
                if stop == StopPositionDecision::DispatchAndStop {
                    return complete_bounded_stop(
                        &mut runtime,
                        checkpoint_store,
                        transaction_checkpoint_table,
                        transaction_checkpoint_name,
                    );
                }
                continue;
            }
        }
        let stop_decision = process_stream_event(
            config,
            &mut runtime,
            StreamCheckpointContext {
                store: checkpoint_store,
                table: transaction_checkpoint_table,
                name: transaction_checkpoint_name,
            },
            SourceStreamEvent {
                header: &header,
                event: &event,
                position,
            },
        )?;
        runtime.last_event_was_gtid = matches!(event, BinlogEvent::MariaDbGtidEvent(_));
        if stop_decision == StopPositionDecision::DispatchAndStop {
            return complete_bounded_stop(
                &mut runtime,
                checkpoint_store,
                transaction_checkpoint_table,
                transaction_checkpoint_name,
            );
        }
    }

    finish_stream(
        config,
        &mut runtime,
        checkpoint_store,
        transaction_checkpoint_table,
        transaction_checkpoint_name,
    )
}

fn replay_ctas_group_candidate<C: StreamCheckpointStore>(
    config: &ApplyBinlogConfig,
    runtime: &mut StreamRuntime,
    checkpoint: StreamCheckpointContext<'_, C>,
    header: &EventHeader,
    event: &BinlogEvent,
    position: StreamEventPosition,
    pending_event: &mut Option<BinlogEventResult>,
) -> Result<Option<StopPositionDecision>, ApplyBinlogError> {
    let next = match runtime.event_receiver.recv() {
        Ok(Ok(next)) => next,
        Ok(Err(error)) => {
            park_ctas_group_barrier(config, runtime, checkpoint, header, event, position)?;
            return Err(source_error(error));
        }
        Err(_) => {
            park_ctas_group_barrier(config, runtime, checkpoint, header, event, position)?;
            return Err(stream_ended_error());
        }
    };
    if !is_ctas_group_candidate(&next.1) {
        *pending_event = Some(Ok(next));
        return Ok(None);
    }
    let group = match collect_replicated_ctas_group(&runtime.event_receiver, next) {
        Ok(group) => group,
        Err(error) => {
            park_ctas_group_barrier(config, runtime, checkpoint, header, event, position)?;
            return Err(error);
        }
    };
    let BinlogEvent::QueryEvent(query) = event else {
        unreachable!("source CREATE query predicate");
    };
    let query_end = position
        .recovered_query_end
        .or_else(|| (header.next_event_position != 0).then_some(header.next_event_position));
    let Some(query_end) = query_end else {
        park_ctas_group_barrier(config, runtime, checkpoint, header, event, position)?;
        return Err(ApplyBinlogError::DdlBlocked(
            "missing physical CREATE Query end position; checkpoint remains blocked".into(),
        ));
    };
    let ddl_event = ddl_event_with_end(
        &config.source_identity,
        &runtime.current_file,
        header,
        query,
        query_end,
    );
    let parsed =
        match parse_replicated_create_group_with_mode(&ddl_event, &query.status_variables, group) {
            Ok(parsed) => parsed,
            Err(reason) => {
                park_ctas_group_barrier_for_event(runtime, checkpoint, &ddl_event)?;
                return Err(ApplyBinlogError::DdlBlocked(format!(
                    "replicated CTAS group rejected at {}:{}: {reason}",
                    ddl_event.binlog_file, ddl_event.event_start_position
                )));
            }
        };
    replay_replicated_create_group(config, runtime, checkpoint, &ddl_event, event, parsed).map(Some)
}

fn is_source_create_query(
    config: &ApplyBinlogConfig,
    state: &StructuredEventState,
    event: &BinlogEvent,
) -> bool {
    let BinlogEvent::QueryEvent(query) = event else {
        return false;
    };
    state.should_apply_schema(&query.database_name)
        && crate::statement::is_create_table_statement(&query.sql_statement)
        && config.source.database.as_deref() == Some(query.database_name.as_str())
}

fn is_ctas_group_candidate(event: &BinlogEvent) -> bool {
    !matches!(
        event,
        BinlogEvent::XidEvent(_)
            | BinlogEvent::MariaDbGtidEvent(_)
            | BinlogEvent::QueryEvent(_)
            | BinlogEvent::RotateEvent(_)
    )
}

fn collect_replicated_ctas_group(
    receiver: &std::sync::mpsc::Receiver<BinlogEventResult>,
    first: (EventHeader, BinlogEvent, StreamEventPosition),
) -> Result<Vec<(EventHeader, BinlogEvent)>, ApplyBinlogError> {
    let mut events = vec![first];
    loop {
        let (_, event, _) = events.last().expect("CTAS group has a first event");
        if matches!(event, BinlogEvent::XidEvent(_)) {
            break;
        }
        let next = receiver
            .recv()
            .map_err(|_| ApplyBinlogError::DdlBlocked("source ended before CTAS XID".into()))?
            .map_err(source_error)?;
        let (_, next_event, _) = &next;
        if !matches!(
            next_event,
            BinlogEvent::RowsQueryEvent(_)
                | BinlogEvent::TableMapEvent(_)
                | BinlogEvent::WriteRowsEvent(_)
                | BinlogEvent::UpdateRowsEvent(_)
                | BinlogEvent::DeleteRowsEvent(_)
                | BinlogEvent::XidEvent(_)
        ) {
            return Err(ApplyBinlogError::DdlBlocked(
                "CTAS group contains an unexpected event".into(),
            ));
        }
        events.push(next);
    }
    Ok(events
        .into_iter()
        .map(|(header, event, _)| (header, event))
        .collect())
}

fn park_ctas_group_barrier<C: StreamCheckpointStore>(
    config: &ApplyBinlogConfig,
    runtime: &mut StreamRuntime,
    checkpoint: StreamCheckpointContext<'_, C>,
    header: &EventHeader,
    event: &BinlogEvent,
    position: StreamEventPosition,
) -> Result<(), ApplyBinlogError> {
    let BinlogEvent::QueryEvent(query) = event else {
        return Ok(());
    };
    if !runtime.state.should_apply_schema(&query.database_name) {
        return Ok(());
    }
    let Some(end) = position
        .recovered_query_end
        .or_else(|| (header.next_event_position != 0).then_some(header.next_event_position))
    else {
        return Ok(());
    };
    let ddl_event = ddl_event_with_end(
        &config.source_identity,
        &runtime.current_file,
        header,
        query,
        end,
    );
    park_ctas_group_barrier_for_event(runtime, checkpoint, &ddl_event)
}

fn park_ctas_group_barrier_for_event<C: StreamCheckpointStore>(
    runtime: &mut StreamRuntime,
    checkpoint: StreamCheckpointContext<'_, C>,
    ddl_event: &DdlEvent,
) -> Result<(), ApplyBinlogError> {
    let mut context = StreamEventContext {
        schema_resolver: &runtime.schema_resolver,
        state: &mut runtime.state,
        target_transaction: &mut runtime.target_transaction,
        checkpoint_store: checkpoint.store,
        transaction_checkpoint_table: checkpoint.table,
        transaction_checkpoint_name: checkpoint.name,
        current_file: &mut runtime.current_file,
        group_config: runtime.group_config,
    };
    flush_grouped_transaction(runtime.applier.executor(), &mut context)?;
    ensure_translation_pending(&runtime.ddl_replay_journal, ddl_event)
}

fn replay_replicated_create_group<C: StreamCheckpointStore>(
    config: &ApplyBinlogConfig,
    runtime: &mut StreamRuntime,
    checkpoint: StreamCheckpointContext<'_, C>,
    ddl_event: &DdlEvent,
    query_event: &BinlogEvent,
    group: ReplicatedCreateGroup,
) -> Result<StopPositionDecision, ApplyBinlogError> {
    let StreamCheckpointContext {
        store: checkpoint_store,
        table: checkpoint_table,
        name: checkpoint_name,
    } = checkpoint;
    let xid_end = u64::from(group.xid_end);
    let stop_decision = ctas_stop_decision(config.source.stop_position, xid_end)?;
    let (Some(checkpoint_table), Some(checkpoint_name)) = (checkpoint_table, checkpoint_name)
    else {
        return Err(ApplyBinlogError::Checkpoint(
            "replicated CTAS requires transactional checkpoint storage".into(),
        ));
    };
    flush_and_validate_ctas_checkpoint(
        runtime,
        checkpoint_store,
        checkpoint_table,
        checkpoint_name,
        ddl_event,
    )?;

    if group.has_primary_key {
        prepare_or_resume_replicated_ctas_table(
            runtime.applier.executor(),
            &runtime.ddl_replay_journal,
            &runtime.semantic_inventory,
            ddl_event,
            query_event,
        )?;
    } else {
        prepare_or_resume_keyless_replicated_ctas(
            &runtime.ddl_replay_journal,
            &runtime.semantic_inventory,
            ddl_event,
            query_event,
        )?;
    }
    runtime
        .schema_resolver
        .invalidate_schema(&ddl_event.schema_name);
    let outcome = ReplicatedCtasReplayContext {
        applier: &mut runtime.applier,
        schema_resolver: &runtime.schema_resolver,
        state: &mut runtime.state,
        target_transaction: &mut runtime.target_transaction,
        current_file: &mut runtime.current_file,
        group_config: runtime.group_config,
        checkpoint_store,
        checkpoint_table,
        checkpoint_name,
        journal: &runtime.ddl_replay_journal,
        ddl_event,
        source_only: !group.has_primary_key,
    }
    .apply(group)?;
    runtime.source_row_transaction_open = false;
    log_stream_progress(&mut runtime.progress, &outcome);
    Ok(stop_decision)
}

fn ctas_stop_decision(
    stop_position: Option<u64>,
    xid_end: u64,
) -> Result<StopPositionDecision, ApplyBinlogError> {
    if let Some(stop) = stop_position
        && stop < xid_end
    {
        return Err(ApplyBinlogError::SourceCommand(format!(
            "stop position {stop} falls inside a replicated CTAS transaction ending at {xid_end}"
        )));
    }
    Ok(if stop_position == Some(xid_end) {
        StopPositionDecision::DispatchAndStop
    } else {
        StopPositionDecision::Dispatch
    })
}

fn flush_and_validate_ctas_checkpoint<C: StreamCheckpointStore>(
    runtime: &mut StreamRuntime,
    checkpoint_store: Option<&C>,
    checkpoint_table: &str,
    checkpoint_name: &str,
    ddl_event: &DdlEvent,
) -> Result<(), ApplyBinlogError> {
    let mut context = StreamEventContext {
        schema_resolver: &runtime.schema_resolver,
        state: &mut runtime.state,
        target_transaction: &mut runtime.target_transaction,
        checkpoint_store,
        transaction_checkpoint_table: Some(checkpoint_table),
        transaction_checkpoint_name: Some(checkpoint_name),
        current_file: &mut runtime.current_file,
        group_config: runtime.group_config,
    };
    flush_grouped_transaction(runtime.applier.executor(), &mut context)?;
    if let Some(store) = checkpoint_store {
        let current = store.load_checkpoint()?;
        ensure_automatic_ddl_checkpoint_predecessor(current.as_ref(), ddl_event)?;
    }
    let ddl_start = BinlogCoordinate {
        file: ddl_event.binlog_file.clone(),
        position: ddl_event.event_start_position,
    };
    ensure_resolved_ddl_checkpoint_advances(checkpoint_store, &ddl_start)
}

pub(super) fn prepare_or_resume_keyless_replicated_ctas<J, S>(
    journal: &J,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    query_event: &BinlogEvent,
) -> Result<(), ApplyBinlogError>
where
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let status = journal
        .read_status(ddl_event)
        .map_err(ApplyBinlogError::Statement)?;
    if status.is_none() {
        ensure_translation_pending(journal, ddl_event)?;
    }
    let status = status.unwrap_or(DdlReplayStatus::TranslationPending);
    let mut evidence =
        capture_replicated_ctas_ddl_evidence(semantic_inventory, journal, ddl_event, query_event)?;
    evidence.transformation_version = super::super::ddl_semantics::SOURCE_ONLY_CTAS_VERSION.into();
    evidence.generated_sql = None;
    evidence.expected_post_state = evidence.pre_state.clone();
    let mut ast: serde_json::Value = serde_json::from_str(&evidence.canonical_ast)
        .map_err(|error| ApplyBinlogError::Statement(format!("CTAS evidence JSON: {error}")))?;
    ast["kind"] = serde_json::json!(super::super::ddl_semantics::SOURCE_ONLY_CTAS_KIND);
    evidence.canonical_ast = serde_json::to_string(&ast)
        .map_err(|error| ApplyBinlogError::Statement(format!("CTAS evidence JSON: {error}")))?;

    match status {
        DdlReplayStatus::TranslationPending => {
            journal
                .prepare(ddl_event, &evidence)
                .map_err(ApplyBinlogError::Statement)?;
            journal
                .mark_applied(ddl_event)
                .map_err(ApplyBinlogError::Statement)?;
        }
        DdlReplayStatus::Prepared => {
            let recorded = journal
                .read_evidence(ddl_event)
                .map_err(ApplyBinlogError::Statement)?
                .ok_or_else(|| {
                    ApplyBinlogError::Statement("replicated CTAS evidence is missing".into())
                })?;
            if recorded == evidence {
                verify_source_only_keyless_ctas(journal, semantic_inventory, ddl_event, &evidence)?;
                journal
                    .mark_applied(ddl_event)
                    .map_err(ApplyBinlogError::Statement)?;
            } else {
                recover_old_keyless_ctas(
                    journal,
                    semantic_inventory,
                    ddl_event,
                    &evidence,
                    status,
                )?;
            }
        }
        DdlReplayStatus::Blocked => {
            recover_old_keyless_ctas(journal, semantic_inventory, ddl_event, &evidence, status)?;
        }
        DdlReplayStatus::Applied => {
            verify_source_only_keyless_ctas(journal, semantic_inventory, ddl_event, &evidence)?;
        }
        _ => {
            return Err(ApplyBinlogError::DdlBlocked(format!(
                "keyless replicated CTAS journal status {} is not replayable at {}:{}",
                status.as_str(),
                ddl_event.binlog_file,
                ddl_event.event_start_position
            )));
        }
    }
    Ok(())
}

fn recover_old_keyless_ctas<J, S>(
    journal: &J,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    source_only_evidence: &crate::live::ddl_semantics::DdlSemanticEvidence,
    status: DdlReplayStatus,
) -> Result<(), ApplyBinlogError>
where
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let recorded = journal
        .read_evidence(ddl_event)
        .map_err(ApplyBinlogError::Statement)?
        .ok_or_else(|| ApplyBinlogError::Statement("replicated CTAS evidence is missing".into()))?;
    ensure_old_keyless_ctas_evidence(ddl_event, &recorded)?;
    let observed = semantic_inventory
        .observe_target_state_with_evidence(&ddl_event.raw_sql, &recorded)
        .map_err(ApplyBinlogError::Statement)?;
    if observed != recorded.pre_state {
        return Err(ApplyBinlogError::DdlBlocked(
            "old keyless CTAS target is present or differs from its recorded absent pre-state"
                .into(),
        ));
    }
    if status == DdlReplayStatus::Prepared {
        journal
            .mark_blocked(ddl_event)
            .map_err(ApplyBinlogError::Statement)?;
    }
    journal
        .recover_blocked(ddl_event, source_only_evidence)
        .map_err(ApplyBinlogError::Statement)
}

fn verify_source_only_keyless_ctas<J, S>(
    journal: &J,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    source_only_evidence: &crate::live::ddl_semantics::DdlSemanticEvidence,
) -> Result<(), ApplyBinlogError>
where
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let recorded = journal
        .read_evidence(ddl_event)
        .map_err(ApplyBinlogError::Statement)?
        .ok_or_else(|| ApplyBinlogError::Statement("replicated CTAS evidence is missing".into()))?;
    if recorded != *source_only_evidence
        || recorded.generated_sql.is_some()
        || recorded.pre_state != recorded.expected_post_state
    {
        return Err(ApplyBinlogError::DdlBlocked(
            "keyless CTAS journal evidence is not a source-only absent-target record".into(),
        ));
    }
    let observed = semantic_inventory
        .observe_target_state_with_evidence(&ddl_event.raw_sql, &recorded)
        .map_err(ApplyBinlogError::Statement)?;
    if observed != recorded.pre_state {
        return Err(ApplyBinlogError::DdlBlocked(
            "source-only keyless CTAS target is not absent as recorded".into(),
        ));
    }
    Ok(())
}

fn ensure_old_keyless_ctas_evidence(
    ddl_event: &DdlEvent,
    evidence: &crate::live::ddl_semantics::DdlSemanticEvidence,
) -> Result<(), ApplyBinlogError> {
    let generated_sql = evidence.generated_sql.as_deref().ok_or_else(|| {
        ApplyBinlogError::DdlBlocked("old keyless CTAS generated SQL is missing".into())
    })?;
    let (source_table, source_is_keyless) = parse_keyless_ctas_create(&ddl_event.raw_sql, false)?;
    let (generated_table, generated_is_keyless) = parse_keyless_ctas_create(generated_sql, true)?;
    if source_table != generated_table || !source_is_keyless || !generated_is_keyless {
        return Err(ApplyBinlogError::DdlBlocked(
            "old prepared CTAS evidence does not describe this keyless table".into(),
        ));
    }
    Ok(())
}

fn parse_keyless_ctas_create(
    sql: &str,
    translated: bool,
) -> Result<(String, bool), ApplyBinlogError> {
    let sql = if translated {
        match sql.rsplit_once(") ENGINE=") {
            Some((definition, options)) if options.starts_with("InnoDB") => {
                format!("{definition})")
            }
            Some(_) => {
                return Err(ApplyBinlogError::DdlBlocked(
                    "old keyless CTAS generated SQL has unsupported table options".into(),
                ));
            }
            None => sql.to_owned(),
        }
    } else {
        sql.to_owned()
    };
    let operation = super::super::ddl_semantics::parse_replicated_ctas_operation_with_mode(
        &sql,
        super::super::query_charset_context::SourceSqlMode(None),
    )
    .map_err(|error| {
        ApplyBinlogError::DdlBlocked(format!("old keyless CTAS CREATE is invalid: {error}"))
    })?;
    let is_keyless = operation
        .create_table_ast
        .as_ref()
        .is_some_and(|create_table| create_table.primary_key.is_empty());
    Ok((operation.primary_object, is_keyless))
}

pub(super) fn prepare_or_resume_replicated_ctas_table<E, J, S>(
    executor: &E,
    journal: &J,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    query_event: &BinlogEvent,
) -> Result<(), ApplyBinlogError>
where
    E: TargetExecutor,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let status = journal
        .read_status(ddl_event)
        .map_err(ApplyBinlogError::Statement)?;
    if status.is_none() {
        ensure_translation_pending(journal, ddl_event)?;
    }
    let status = status.unwrap_or(DdlReplayStatus::TranslationPending);
    match status {
        DdlReplayStatus::TranslationPending => {
            let evidence = capture_replicated_ctas_ddl_evidence(
                semantic_inventory,
                journal,
                ddl_event,
                query_event,
            )?;
            execute_replicated_create(
                executor,
                journal,
                semantic_inventory,
                ddl_event,
                evidence,
                true,
            )
        }
        DdlReplayStatus::Prepared | DdlReplayStatus::Applied => resume_replicated_ctas_table(
            executor,
            journal,
            semantic_inventory,
            ddl_event,
            query_event,
            status,
        ),
        _ => Err(ApplyBinlogError::DdlBlocked(format!(
            "replicated CTAS journal status {} is not replayable at {}:{}",
            status.as_str(),
            ddl_event.binlog_file,
            ddl_event.event_start_position
        ))),
    }
}

fn resume_replicated_ctas_table<E, J, S>(
    executor: &E,
    journal: &J,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    query_event: &BinlogEvent,
    status: DdlReplayStatus,
) -> Result<(), ApplyBinlogError>
where
    E: TargetExecutor,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let evidence = journal
        .read_evidence(ddl_event)
        .map_err(ApplyBinlogError::Statement)?
        .ok_or_else(|| ApplyBinlogError::Statement("replicated CTAS evidence is missing".into()))?;
    let status_variables = match query_event {
        BinlogEvent::QueryEvent(query) => query.status_variables.as_slice(),
        _ => &[],
    };
    super::super::ddl_semantics::validate_replayed_source_mode(&evidence, status_variables)
        .map_err(ApplyBinlogError::DdlBlocked)?;
    let observed = semantic_inventory
        .observe_target_state_with_evidence(&ddl_event.raw_sql, &evidence)
        .map_err(ApplyBinlogError::Statement)?;
    if observed == evidence.expected_post_state {
        ensure_replicated_ctas_table_empty(semantic_inventory, ddl_event)?;
        if status == DdlReplayStatus::Prepared {
            journal
                .mark_applied(ddl_event)
                .map_err(ApplyBinlogError::Statement)?;
        }
        return Ok(());
    }
    if status == DdlReplayStatus::Prepared && observed == evidence.pre_state {
        return execute_replicated_create(
            executor,
            journal,
            semantic_inventory,
            ddl_event,
            evidence,
            false,
        );
    }
    if status == DdlReplayStatus::Prepared {
        journal
            .mark_blocked(ddl_event)
            .map_err(ApplyBinlogError::Statement)?;
    }
    Err(ApplyBinlogError::DdlBlocked(format!(
        "replicated CTAS target differs from its journal evidence at {}:{}",
        ddl_event.binlog_file, ddl_event.event_start_position
    )))
}

fn execute_replicated_create<E, J, S>(
    executor: &E,
    journal: &J,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    evidence: crate::live::ddl_semantics::DdlSemanticEvidence,
    prepare: bool,
) -> Result<(), ApplyBinlogError>
where
    E: TargetExecutor,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let target_sql = evidence.generated_sql.clone().ok_or_else(|| {
        ApplyBinlogError::Statement("replicated CREATE evidence lacks generated SQL".into())
    })?;
    if prepare {
        journal
            .prepare(ddl_event, &evidence)
            .map_err(ApplyBinlogError::Statement)?;
    }
    if let Err(error) = executor.execute(&crate::target::SqlStatement {
        sql: target_sql,
        params: Vec::new(),
    }) {
        return Err(ApplyBinlogError::DdlBlocked(format!(
            "replicated CTAS target CREATE failed at {}:{}; prepared evidence remains replayable: {error}",
            ddl_event.binlog_file, ddl_event.event_start_position
        )));
    }
    verify_automatic_ddl_postcondition(semantic_inventory, journal, ddl_event, &evidence)?;
    journal
        .mark_applied(ddl_event)
        .map_err(ApplyBinlogError::Statement)
}

pub(super) fn ensure_replicated_ctas_table_empty<S: DdlSemanticInventory>(
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
) -> Result<(), ApplyBinlogError> {
    let table = super::super::ddl_semantics::parse_ddl_operation_with_mode(
        &ddl_event.raw_sql,
        super::super::query_charset_context::SourceSqlMode(None),
    )
    .map_err(ApplyBinlogError::Statement)?
    .primary_object;
    let row_count = semantic_inventory
        .read_target_table_row_count(&table)
        .map_err(ApplyBinlogError::Statement)?;
    if row_count == 0 {
        return Ok(());
    }
    Err(ApplyBinlogError::DdlBlocked(format!(
        "replicated CTAS restart found {} existing rows in {}.{}",
        row_count, ddl_event.schema_name, table
    )))
}

fn source_event_position(
    header: &EventHeader,
    cursor: u64,
) -> Result<StreamEventPosition, ApplyBinlogError> {
    let end = if header.next_event_position == 0 {
        cursor
            .checked_add(u64::from(header.event_length))
            .ok_or_else(|| ApplyBinlogError::DdlBlocked("CTAS event position overflow".into()))?
    } else {
        u64::from(header.next_event_position)
    };
    let start = end
        .checked_sub(u64::from(header.event_length))
        .ok_or_else(|| ApplyBinlogError::DdlBlocked("CTAS event start underflow".into()))?;
    Ok(StreamEventPosition {
        start,
        recovered_query_end: None,
    })
}

fn source_event_next_position(header: &EventHeader, start: u64) -> Result<u64, ApplyBinlogError> {
    start
        .checked_add(u64::from(header.event_length))
        .ok_or_else(|| ApplyBinlogError::DdlBlocked("CTAS event position overflow".into()))
}

fn apply_replicated_ctas_metadata_event<E: TargetExecutor, R: TableSchemaResolver>(
    applier: &mut RowApplier<E>,
    schema_resolver: &R,
    state: &mut StructuredEventState,
    current_file: &str,
    header: &EventHeader,
    event: &BinlogEvent,
    position: StreamEventPosition,
) -> Result<(), ApplyBinlogError> {
    state.record_event_position(position.start, None);
    let outcome =
        handle_structured_event(applier, schema_resolver, state, current_file, header, event)?;
    if outcome.policy == EventPolicy::CommitTransaction {
        return Err(ApplyBinlogError::DdlBlocked(
            "CTAS metadata event unexpectedly ended its source transaction".into(),
        ));
    }
    Ok(())
}

fn apply_replicated_ctas_write<E: TransactionalTargetExecutor>(
    applier: &mut RowApplier<E>,
    state: &mut StructuredEventState,
    target_transaction: &mut TargetTransaction,
    current_file: &str,
    rows: &mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent,
    position: StreamEventPosition,
) -> Result<(), ApplyBinlogError> {
    target_transaction.begin_if_needed(applier.executor())?;
    state.record_event_position(position.start, None);
    let coordinate = BinlogCoordinate {
        file: current_file.to_string(),
        position: position.start,
    };
    if let Err(error) = apply_ctas_write_rows_event(applier, state, &coordinate, rows) {
        target_transaction.rollback_if_open(applier.executor())?;
        return Err(error);
    }
    Ok(())
}

pub(super) struct ReplicatedCtasReplayContext<'a, E, R, C, J> {
    pub(super) applier: &'a mut RowApplier<E>,
    pub(super) schema_resolver: &'a R,
    pub(super) state: &'a mut StructuredEventState,
    pub(super) target_transaction: &'a mut TargetTransaction,
    pub(super) current_file: &'a mut String,
    pub(super) group_config: TargetTransactionGroupConfig,
    pub(super) checkpoint_store: Option<&'a C>,
    pub(super) checkpoint_table: &'a str,
    pub(super) checkpoint_name: &'a str,
    pub(super) journal: &'a J,
    pub(super) ddl_event: &'a DdlEvent,
    pub(super) source_only: bool,
}

impl<E, R, C, J> ReplicatedCtasReplayContext<'_, E, R, C, J>
where
    E: TransactionalTargetExecutor,
    R: TableSchemaResolver,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
{
    pub(super) fn apply(
        mut self,
        group: ReplicatedCreateGroup,
    ) -> Result<StructuredEventOutcome, ApplyBinlogError> {
        if self.source_only {
            let cursor = self.source_only_group_end_cursor(&group)?;
            return self.apply_xid(group.xid_header, group.xid_event, group.xid_end, cursor);
        }
        let cursor = self.apply_annotation(group.annotation, group.annotation_bytes)?;
        let cursor = self.apply_table_map(group.table_map_header, group.table_map, cursor)?;
        let cursor = self.apply_writes(group.writes, cursor)?;
        self.apply_xid(group.xid_header, group.xid_event, group.xid_end, cursor)
    }

    fn source_only_group_end_cursor(
        &self,
        group: &ReplicatedCreateGroup,
    ) -> Result<u64, ApplyBinlogError> {
        let event_bytes = group
            .table_map_header
            .event_length
            .checked_add(
                group
                    .writes
                    .iter()
                    .try_fold(0_u32, |total, (header, _)| {
                        total.checked_add(header.event_length)
                    })
                    .ok_or_else(|| {
                        ApplyBinlogError::DdlBlocked("CTAS group position overflow".into())
                    })?,
            )
            .ok_or_else(|| ApplyBinlogError::DdlBlocked("CTAS group position overflow".into()))?;
        self.ddl_event
            .event_end_position
            .checked_add(u64::from(group.annotation_bytes))
            .and_then(|cursor| cursor.checked_add(u64::from(event_bytes)))
            .ok_or_else(|| ApplyBinlogError::DdlBlocked("CTAS group position overflow".into()))
    }

    fn apply_annotation(
        &mut self,
        annotation: Option<(
            EventHeader,
            mysql_cdc::events::rows_query_event::RowsQueryEvent,
        )>,
        annotation_bytes: u32,
    ) -> Result<u64, ApplyBinlogError> {
        let cursor = self.ddl_event.event_end_position;
        let Some((header, annotation)) = annotation else {
            return cursor
                .checked_add(u64::from(annotation_bytes))
                .ok_or_else(|| {
                    ApplyBinlogError::DdlBlocked("CTAS group position overflow".into())
                });
        };
        let event = BinlogEvent::RowsQueryEvent(annotation);
        self.apply_metadata_event(&header, &event, cursor)
    }

    fn apply_table_map(
        &mut self,
        header: EventHeader,
        table_map: MysqlCdcTableMapEvent,
        cursor: u64,
    ) -> Result<u64, ApplyBinlogError> {
        let event = BinlogEvent::TableMapEvent(table_map);
        self.apply_metadata_event(&header, &event, cursor)
    }

    fn apply_metadata_event(
        &mut self,
        header: &EventHeader,
        event: &BinlogEvent,
        cursor: u64,
    ) -> Result<u64, ApplyBinlogError> {
        let position = source_event_position(header, cursor)?;
        apply_replicated_ctas_metadata_event(
            self.applier,
            self.schema_resolver,
            self.state,
            self.current_file,
            header,
            event,
            position,
        )?;
        source_event_next_position(header, position.start)
    }

    fn apply_writes(
        &mut self,
        writes: Vec<(
            EventHeader,
            mysql_cdc::events::row_events::write_rows_event::WriteRowsEvent,
        )>,
        mut cursor: u64,
    ) -> Result<u64, ApplyBinlogError> {
        for (header, rows) in writes {
            let position = source_event_position(&header, cursor)?;
            cursor = source_event_next_position(&header, position.start)?;
            apply_replicated_ctas_write(
                self.applier,
                self.state,
                self.target_transaction,
                self.current_file,
                &rows,
                position,
            )?;
        }
        Ok(cursor)
    }

    fn apply_xid(
        &mut self,
        header: EventHeader,
        xid: mysql_cdc::events::xid_event::XidEvent,
        xid_end: u32,
        cursor: u64,
    ) -> Result<StructuredEventOutcome, ApplyBinlogError> {
        let xid_end = BinlogCoordinate {
            file: self.current_file.clone(),
            position: u64::from(xid_end),
        };
        self.target_transaction
            .begin_if_needed(self.applier.executor())?;
        let transition = self
            .journal
            .checkpoint_transition_statement(self.ddl_event)
            .map_err(ApplyBinlogError::Statement)?;
        if let Err(error) = self.applier.executor().execute(&transition) {
            self.target_transaction
                .rollback_if_open(self.applier.executor())?;
            return Err(ApplyBinlogError::Target(error.to_string()));
        }
        let xid_event = BinlogEvent::XidEvent(xid);
        let xid_position = source_event_position(&header, cursor)?;
        self.state.record_event_position(xid_position.start, None);
        let mut context = StreamEventContext {
            schema_resolver: self.schema_resolver,
            state: self.state,
            target_transaction: self.target_transaction,
            checkpoint_store: self.checkpoint_store,
            transaction_checkpoint_table: Some(self.checkpoint_table),
            transaction_checkpoint_name: Some(self.checkpoint_name),
            current_file: self.current_file,
            group_config: self.group_config,
        };
        let outcome =
            apply_stream_event_transactionally(self.applier, &mut context, &header, &xid_event)?;
        flush_grouped_transaction(self.applier.executor(), &mut context)?;
        if outcome.resume_coordinate.as_ref() != Some(&xid_end) {
            return Err(ApplyBinlogError::Checkpoint(
                "replicated CTAS checkpoint did not end at its XID".into(),
            ));
        }
        Ok(outcome)
    }
}

pub(super) struct StreamRuntime {
    applier: RowApplier<crate::mysql_client::PersistentTargetExecutor>,
    ddl_replay_journal: MySqlDdlReplayJournal,
    semantic_inventory: LiveDdlSemanticInventory,
    schema_resolver: TargetInventorySchemaResolver,
    event_receiver: std::sync::mpsc::Receiver<BinlogEventResult>,
    current_file: String,
    state: StructuredEventState,
    progress: StreamProgress,
    target_transaction: TargetTransaction,
    group_config: TargetTransactionGroupConfig,
    source_identity: String,
    source_row_transaction_open: bool,
    last_event_was_gtid: bool,
}

impl StreamRuntime {
    pub(super) fn initialize(config: &ApplyBinlogConfig) -> Result<Self, ApplyBinlogError> {
        let mut config = config.clone();
        let (applier, ddl_replay_journal) = initialize_target_services(&mut config)?;
        let semantic_inventory = initialize_semantic_inventory(&config)?;
        let schema_resolver = TargetInventorySchemaResolver::new(&config);
        let (event_receiver, current_file) = start_binlog_receiver(&config)?;
        let start_coordinate = BinlogCoordinate {
            file: config.source.binlog_file.clone(),
            position: config.source.start_position,
        };
        Ok(Self {
            applier,
            ddl_replay_journal,
            semantic_inventory,
            schema_resolver,
            event_receiver,
            current_file,
            state: StructuredEventState::new(config.source.database.clone()),
            progress: StreamProgress::new(start_coordinate),
            target_transaction: TargetTransaction::default(),
            group_config: TargetTransactionGroupConfig::from_apply_config(&config),
            source_identity: config.source_identity.clone(),
            source_row_transaction_open: false,
            last_event_was_gtid: false,
        })
    }
}

fn initialize_target_services(
    config: &mut ApplyBinlogConfig,
) -> Result<
    (
        RowApplier<crate::mysql_client::PersistentTargetExecutor>,
        MySqlDdlReplayJournal,
    ),
    ApplyBinlogError,
> {
    let executor = crate::mysql_client::PersistentTargetExecutor::new_for_stream(config)
        .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
    executor
        .acquire_stream_lease(&format!("cdc-stream:{}", config.target.database))
        .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
    let applier = RowApplier::new(executor);
    let ddl_replay_journal =
        MySqlDdlReplayJournal::new(&config.target, "cdc.ddl_replay_journal".to_string());
    validate_ddl_replay_barrier(applier.executor(), &ddl_replay_journal, config)?;
    Ok((applier, ddl_replay_journal))
}

fn validate_ddl_replay_barrier(
    executor: &crate::mysql_client::PersistentTargetExecutor,
    journal: &MySqlDdlReplayJournal,
    config: &mut ApplyBinlogConfig,
) -> Result<(), ApplyBinlogError> {
    let mut barrier = journal
        .earliest_barrier(&config.source_identity)
        .map_err(ApplyBinlogError::Statement)?;
    let position_repair_needed = barrier.as_ref().is_some_and(|pending| {
        pending.binlog_file == config.source.binlog_file
            && pending.event_start_position == 0
            && pending.status == DdlReplayStatus::TranslationPending
    });
    if position_repair_needed {
        if let Ok(approval) = std::env::var(SOURCE_ONLY_CREATE_APPROVAL_ENV) {
            config.source.start_position =
                finish_approved_source_only_group(executor, journal, config, &approval)?;
            barrier = journal
                .earliest_barrier(&config.source_identity)
                .map_err(ApplyBinlogError::Statement)?;
        } else if let Ok(approval) = std::env::var(APPROVAL_ENV) {
            return reanchor_pending_position(config, journal, &approval);
        }
    }
    crate::live::ddl_replay_journal::enforce_no_overtake(
        barrier.as_ref(),
        &config.source.binlog_file,
        config.source.start_position,
    )
    .map_err(ApplyBinlogError::Statement)
}

fn initialize_semantic_inventory(
    config: &ApplyBinlogConfig,
) -> Result<LiveDdlSemanticInventory, ApplyBinlogError> {
    let source_schema = config.source.database.clone().ok_or_else(|| {
        ApplyBinlogError::Config(
            "automatic DDL semantic inventory requires a source database".to_string(),
        )
    })?;
    Ok(LiveDdlSemanticInventory::new(
        source_inventory_config(config),
        target_inventory_config(config),
        source_schema,
        config.target.database.clone(),
    ))
}

fn start_binlog_receiver(
    config: &ApplyBinlogConfig,
) -> Result<(std::sync::mpsc::Receiver<BinlogEventResult>, String), ApplyBinlogError> {
    let mut client = BinlogClient::new(replica_options_from_source(&config.source)?);
    let initial_position = config.source.start_position;
    let events = client.replicate().map_err(source_error)?;
    let receiver = spawn_read_ahead_reader(client, events, initial_position);
    Ok((receiver, config.source.binlog_file.clone()))
}

#[derive(Clone, Copy)]
pub(super) struct StreamCheckpointContext<'a, C> {
    store: Option<&'a C>,
    table: Option<&'a str>,
    name: Option<&'a str>,
}

#[derive(Clone, Copy)]
pub(super) struct SourceStreamEvent<'a> {
    pub(super) header: &'a EventHeader,
    pub(super) event: &'a BinlogEvent,
    pub(super) position: StreamEventPosition,
}

pub(super) fn process_stream_event<C>(
    config: &ApplyBinlogConfig,
    runtime: &mut StreamRuntime,
    checkpoint: StreamCheckpointContext<'_, C>,
    input: SourceStreamEvent<'_>,
) -> Result<StopPositionDecision, ApplyBinlogError>
where
    C: StreamCheckpointStore,
{
    let stop_decision = match stop_position_decision(
        config.source.stop_position,
        input.header,
        runtime.source_row_transaction_open,
    ) {
        Ok(decision) => decision,
        Err(error) => {
            rollback_stream_transaction(runtime)?;
            return Err(error);
        }
    };
    let mut state = std::mem::replace(
        &mut runtime.state,
        StructuredEventState::new(config.source.database.clone()),
    );
    let mut progress = runtime.progress.clone();
    let mut source_row_transaction_open = runtime.source_row_transaction_open;
    let result = process_stream_event_core_after_stop_decision(
        &mut state,
        &mut progress,
        &mut source_row_transaction_open,
        input,
        stop_decision,
        |state, input| dispatch_stream_event(runtime, state, &checkpoint, input),
    );
    runtime.state = state;
    runtime.progress = progress;
    runtime.source_row_transaction_open = source_row_transaction_open;
    if let Ok((_, _outcome)) = &result {
        #[cfg(feature = "integration-failpoints")]
        if _outcome.policy == EventPolicy::CommitTransaction
            && !runtime.target_transaction.is_open()
        {
            super::super::wait_for_integration_barrier(
                super::super::IntegrationFailpoint::SourceConnectionLoss,
                "after-committed-event",
            );
        }
    }
    result.map(|(stop_decision, _)| stop_decision)
}

fn process_stream_event_core_after_stop_decision<D>(
    state: &mut StructuredEventState,
    progress: &mut StreamProgress,
    source_row_transaction_open: &mut bool,
    input: SourceStreamEvent<'_>,
    stop_decision: StopPositionDecision,
    mut dispatch: D,
) -> Result<(StopPositionDecision, StructuredEventOutcome), ApplyBinlogError>
where
    D: FnMut(
        &mut StructuredEventState,
        SourceStreamEvent<'_>,
    ) -> Result<StructuredEventOutcome, ApplyBinlogError>,
{
    state.record_event_position(input.position.start, input.position.recovered_query_end);
    let outcome = dispatch(state, input)?;
    log_stream_progress(progress, &outcome);
    update_source_row_transaction_state(source_row_transaction_open, input.event);
    Ok((stop_decision, outcome))
}

fn dispatch_stream_event<C>(
    runtime: &mut StreamRuntime,
    state: &mut StructuredEventState,
    checkpoint: &StreamCheckpointContext<'_, C>,
    input: SourceStreamEvent<'_>,
) -> Result<StructuredEventOutcome, ApplyBinlogError>
where
    C: StreamCheckpointStore,
{
    let StreamRuntime {
        applier,
        ddl_replay_journal,
        semantic_inventory,
        schema_resolver,
        current_file,
        target_transaction,
        group_config,
        source_identity,
        ..
    } = runtime;
    let mut context = StreamEventContext {
        schema_resolver,
        state,
        target_transaction,
        checkpoint_store: checkpoint.store,
        transaction_checkpoint_table: checkpoint.table,
        transaction_checkpoint_name: checkpoint.name,
        current_file,
        group_config: *group_config,
    };
    dispatch_ddl_or_transactional_event(
        applier,
        ddl_replay_journal,
        semantic_inventory,
        source_identity,
        &mut context,
        input,
    )
}

fn dispatch_ddl_or_transactional_event<C>(
    applier: &mut RowApplier<crate::mysql_client::PersistentTargetExecutor>,
    ddl_replay_journal: &MySqlDdlReplayJournal,
    semantic_inventory: &LiveDdlSemanticInventory,
    source_identity: &str,
    context: &mut StreamEventContext<'_, TargetInventorySchemaResolver, C>,
    input: SourceStreamEvent<'_>,
) -> Result<StructuredEventOutcome, ApplyBinlogError>
where
    C: StreamCheckpointStore,
{
    match handle_ddl_event(
        applier,
        ddl_replay_journal,
        semantic_inventory,
        source_identity,
        context,
        input.header,
        input.event,
    )? {
        Some(outcome) => Ok(outcome),
        None => apply_stream_event_transactionally(applier, context, input.header, input.event),
    }
}

#[derive(Clone, Copy)]
pub(super) struct StreamEventPosition {
    start: u64,
    recovered_query_end: Option<u32>,
}

type BinlogEventResult = Result<(EventHeader, BinlogEvent, StreamEventPosition), MysqlCdcError>;

pub(super) fn spawn_read_ahead_reader(
    mut client: BinlogClient,
    mut events: mysql_cdc::binlog_events::BinlogEvents,
    initial_position: u64,
) -> std::sync::mpsc::Receiver<BinlogEventResult> {
    let (sender, receiver) = std::sync::mpsc::sync_channel(READ_AHEAD_EVENT_BUFFER);
    thread::spawn(move || {
        let mut source_position = initial_position;
        let mut zero_query_position = ZeroQueryPosition::default();
        for result in &mut events {
            let stop_after_send = result.is_err();
            let result = result.map(|(header, event)| {
                let event_position = StreamEventPosition {
                    start: source_position,
                    recovered_query_end: zero_query_position.observe(&header, &event),
                };
                source_position = next_source_position(source_position, &header, &event);
                client.commit(&header, &event);
                (header, event, event_position)
            });
            if sender.send(result).is_err() || stop_after_send {
                return;
            }
        }
    });
    receiver
}

fn next_source_position(current_position: u64, header: &EventHeader, event: &BinlogEvent) -> u64 {
    if let BinlogEvent::RotateEvent(rotate) = event {
        return rotate.binlog_position;
    }
    if header.next_event_position > 0 {
        return u64::from(header.next_event_position);
    }
    current_position.saturating_add(u64::from(header.event_length))
}

pub(super) fn replica_options_from_source(
    source: &SourceBinlogConfig,
) -> Result<ReplicaOptions, ApplyBinlogError> {
    let server_id = source
        .stop_never_slave_server_id
        .unwrap_or(DEFAULT_REPLICA_SERVER_ID);

    Ok(ReplicaOptions {
        port: source.port,
        hostname: source.host.clone(),
        ssl_mode: SslMode::Disabled,
        ssl_ca_file: None,
        username: source.user.clone(),
        password: source.password.clone(),
        database: source.database.clone(),
        server_id,
        blocking: true,
        heartbeat_interval: Duration::from_secs(MYSQL_CDC_HEARTBEAT_SECONDS),
        binlog: binlog_options_from_source_position(
            source.binlog_file.clone(),
            source.start_position,
        )?,
    })
}

pub(super) fn binlog_options_from_source_position(
    filename: String,
    position: u64,
) -> Result<BinlogOptions, ApplyBinlogError> {
    let position = u32::try_from(position).map_err(|_| {
        ApplyBinlogError::Config(format!(
            "start position {position} exceeds mysql_cdc u32 position limit"
        ))
    })?;
    Ok(BinlogOptions::from_position(filename, position))
}

pub(super) fn verify_source_binlog_contract(
    config: &ApplyBinlogConfig,
) -> Result<(), ApplyBinlogError> {
    let reader = MariaDbInventoryReader::new(source_inventory_config(config));
    let settings = reader
        .read_source_binlog_settings()
        .map_err(|error| ApplyBinlogError::SourceCommand(error.to_string()))?;
    validate_source_binlog_settings(&settings)
}

pub(super) fn validate_source_binlog_settings(
    settings: &SourceBinlogSettings,
) -> Result<(), ApplyBinlogError> {
    if settings.format.eq_ignore_ascii_case("ROW")
        && settings.row_image.eq_ignore_ascii_case("FULL")
    {
        return Ok(());
    }
    Err(ApplyBinlogError::Config(format!(
        "stream-binlog requires source binlog_format=ROW and binlog_row_image=FULL; found format={} row_image={}",
        settings.format, settings.row_image
    )))
}

pub(super) fn source_inventory_config(config: &ApplyBinlogConfig) -> InventoryConfig {
    InventoryConfig {
        host: config.source.host.clone(),
        port: config.source.port,
        user: config.source.user.clone(),
        password: config.source.password.clone(),
        endpoint_role: InventoryEndpointRole::Source,
        use_tls: false,
        tls_ca_file: None,
        ..InventoryConfig::default()
    }
}

pub(super) fn target_inventory_config(config: &ApplyBinlogConfig) -> InventoryConfig {
    InventoryConfig {
        host: config.target.host.clone(),
        port: config.target.port,
        user: config.target.user.clone(),
        password: config.target.password.clone(),
        endpoint_role: InventoryEndpointRole::Target,
        use_tls: true,
        tls_ca_file: Some(config.target.tls_ca_file.clone()),
        ..InventoryConfig::default()
    }
}
