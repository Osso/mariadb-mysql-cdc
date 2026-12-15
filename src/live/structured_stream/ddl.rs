use super::account_ddl::{UNLOCK_APPROVAL_ENV, handle_account_ddl};
use super::*;
use crate::live::ddl_semantics::{
    DDL_TRANSFORMATION_VERSION, DdlTransformation, plain_drop_table,
    supports_drop_columns_if_exists, supports_drop_procedure, supports_drop_trigger_if_exists,
    supports_rename_columns_if_exists, supports_source_only_release_move_procedure_create,
    unsupported_create_reason,
};
use crate::live::query_charset_context::{SourceSqlMode, decode_query_charset_context};
use crate::target::SqlStatement;

const SOURCE_ONLY_CTAS_DROP_VERSION: &str = "source-only-ctas-drop-v1";

pub(super) fn handle_ddl_event<E, R, C, J, S>(
    applier: &mut RowApplier<E>,
    journal: &J,
    semantic_inventory: &S,
    source_identity: &str,
    context: &mut StreamEventContext<'_, R, C>,
    header: &EventHeader,
    event: &BinlogEvent,
) -> Result<Option<StructuredEventOutcome>, ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    R: TableSchemaResolver,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    if header.next_event_position == 0
        && let Some(query) = source_schema_ddl_query(context.state, event)
    {
        if !crate::statement::is_create_table_statement(&query.sql_statement) {
            return Err(ApplyBinlogError::DdlBlocked(format!(
                "unsupported zero-ended DDL in {}; checkpoint remains blocked",
                context.current_file
            )));
        }
        let end = context.state.recovered_query_end.ok_or_else(|| {
            ApplyBinlogError::DdlBlocked(format!(
                "missing physical DDL position in {}; checkpoint remains blocked",
                context.current_file
            ))
        })?;
        let pending = ddl_event_with_end(source_identity, context.current_file, header, query, end);
        return park_untranslated_ddl(applier.executor(), journal, context, &pending, None);
    }
    if let Some(outcome) = handle_account_ddl(
        applier.executor(),
        journal,
        source_identity,
        AutomaticDdlInput {
            context,
            header,
            event,
        },
        || std::env::var(UNLOCK_APPROVAL_ENV).ok(),
    )? {
        return Ok(Some(outcome));
    }
    if let Some(outcome) = handle_automatic_ddl_event(
        applier,
        AutomaticDdlDependencies {
            journal,
            semantic_inventory,
            source_identity,
        },
        AutomaticDdlInput {
            context,
            header,
            event,
        },
    )? {
        return Ok(Some(outcome));
    }
    handle_untranslated_ddl_event(
        applier.executor(),
        journal,
        source_identity,
        context,
        header,
        event,
    )
}

fn handle_untranslated_ddl_event<E, R, C, J>(
    executor: &E,
    journal: &J,
    source_identity: &str,
    context: &mut StreamEventContext<'_, R, C>,
    header: &EventHeader,
    event: &BinlogEvent,
) -> Result<Option<StructuredEventOutcome>, ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    R: TableSchemaResolver,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
{
    let Some((query, ddl_event)) = manual_ddl_event(
        source_identity,
        context.current_file,
        header,
        event,
        context.state,
    ) else {
        return Ok(None);
    };
    let reason = decode_query_charset_context(&query.status_variables)
        .ok()
        .and_then(|query_context| {
            unsupported_create_reason(&ddl_event.raw_sql, SourceSqlMode(query_context.sql_mode))
        });
    park_untranslated_ddl(executor, journal, context, &ddl_event, reason.as_deref())
}

fn park_untranslated_ddl<E, R, C>(
    executor: &E,
    journal: &impl DdlReplayJournal,
    context: &mut StreamEventContext<'_, R, C>,
    event: &DdlEvent,
    reason: Option<&str>,
) -> Result<Option<StructuredEventOutcome>, ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    C: StreamCheckpointStore,
{
    flush_grouped_transaction(executor, context)?;
    ensure_translation_pending(journal, event)?;
    let detail = reason.map_or_else(String::new, |reason| format!(": {reason}"));
    Err(ApplyBinlogError::DdlBlocked(format!(
        "DDL translator unavailable at {}:{}; checkpoint remains blocked{detail}",
        event.binlog_file, event.event_start_position
    )))
}

pub(super) fn ensure_translation_pending(
    journal: &impl DdlReplayJournal,
    event: &DdlEvent,
) -> Result<(), ApplyBinlogError> {
    match journal
        .read_status(event)
        .map_err(ApplyBinlogError::Statement)?
    {
        None => journal
            .record_translation_pending(event)
            .map_err(ApplyBinlogError::Statement),
        Some(DdlReplayStatus::TranslationPending) => Ok(()),
        Some(status) => Err(ApplyBinlogError::Statement(format!(
            "cannot replace automatic DDL journal status {} with translation_pending at {}:{}",
            status.as_str(),
            event.binlog_file,
            event.event_start_position
        ))),
    }
}

pub(super) fn handle_automatic_ddl_event<E, R, C, J, S>(
    applier: &mut RowApplier<E>,
    dependencies: AutomaticDdlDependencies<'_, J, S>,
    input: AutomaticDdlInput<'_, '_, R, C>,
) -> Result<Option<StructuredEventOutcome>, ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    R: TableSchemaResolver,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let AutomaticDdlDependencies {
        journal,
        semantic_inventory,
        source_identity,
    } = dependencies;
    let AutomaticDdlInput {
        context,
        header,
        event,
    } = input;

    let Some((query, ddl_event)) = automatically_handled_ddl_event(
        source_identity,
        context.current_file,
        header,
        event,
        context.state,
    ) else {
        return Ok(None);
    };

    flush_grouped_transaction(applier.executor(), context)?;
    let status = journal
        .read_status(&ddl_event)
        .map_err(ApplyBinlogError::Statement)?;
    let outcome = match status {
        Some(DdlReplayStatus::Prepared) => {
            if recover_legacy_json_alias(
                applier.executor(),
                journal,
                semantic_inventory,
                context,
                event,
                &ddl_event,
                DdlReplayStatus::Prepared,
            )? {
                resolved_ddl_outcome(ddl_event.clone())
            } else {
                reconcile_prepared_automatic_ddl(
                    applier.executor(),
                    journal,
                    semantic_inventory,
                    context,
                    event,
                    &ddl_event,
                )?;
                resolved_ddl_outcome(ddl_event)
            }
        }
        Some(DdlReplayStatus::Blocked) => {
            if recover_legacy_json_alias(
                applier.executor(),
                journal,
                semantic_inventory,
                context,
                event,
                &ddl_event,
                DdlReplayStatus::Blocked,
            )? {
                resolved_ddl_outcome(ddl_event.clone())
            } else {
                recover_blocked_automatic_ddl(
                    applier.executor(),
                    journal,
                    semantic_inventory,
                    context,
                    event,
                    &ddl_event,
                )?;
                resolved_ddl_outcome(ddl_event)
            }
        }
        _ => match replay_action(&ddl_event, status).map_err(ApplyBinlogError::Statement)? {
            DdlReplayAction::PrepareAndExecute => prepare_and_execute_automatic_ddl(
                applier,
                journal,
                semantic_inventory,
                AutomaticDdlInput {
                    context,
                    header,
                    event,
                },
                &ddl_event,
            )?,
            DdlReplayAction::CheckpointOnly => checkpoint_only_automatic_ddl(
                applier.executor(),
                journal,
                context,
                event,
                &ddl_event,
            )?,
            DdlReplayAction::AlreadyCheckpointed => resolved_ddl_outcome(ddl_event.clone()),
        },
    };
    context
        .schema_resolver
        .invalidate_schema(&query.database_name);
    Ok(Some(outcome))
}

pub(super) fn prepare_and_execute_automatic_ddl<E, R, C, J, S>(
    applier: &mut RowApplier<E>,
    journal: &J,
    semantic_inventory: &S,
    input: AutomaticDdlInput<'_, '_, R, C>,
    ddl_event: &DdlEvent,
) -> Result<StructuredEventOutcome, ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    R: TableSchemaResolver,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let AutomaticDdlInput {
        context,
        header: _,
        event,
    } = input;
    let mode = source_sql_mode(event)?;
    let operation =
        super::super::ddl_semantics::parse_ddl_operation_with_mode(&ddl_event.raw_sql, mode).ok();
    let planned_alter = operation
        .as_ref()
        .and_then(|operation| operation.alter_table_ast.as_ref())
        .is_some_and(|ast| ast.needs_guarded_replay_plan());
    let planned_create = operation
        .as_ref()
        .is_some_and(|operation| operation.create_table_ast.is_some());
    let (transformation, mut evidence) = if planned_create || planned_alter {
        let evidence =
            capture_automatic_ddl_evidence(semantic_inventory, journal, ddl_event, event)?;
        if evidence.transformation_version != DDL_TRANSFORMATION_VERSION
            || (planned_create && evidence.generated_sql.is_none())
        {
            return Err(ApplyBinlogError::Statement(
                "DDL evidence is missing a deterministic replay plan".to_string(),
            ));
        }
        (
            DdlTransformation {
                version: DDL_TRANSFORMATION_VERSION,
                target_sql: evidence.generated_sql.clone(),
            },
            evidence,
        )
    } else {
        let status_variables = match event {
            BinlogEvent::QueryEvent(query) => query.status_variables.as_slice(),
            _ => &[],
        };
        let transformation = match semantic_inventory
            .transform_sql_with_query_context(&ddl_event.raw_sql, status_variables)
        {
            Ok(transformation) => transformation,
            Err(error) => {
                ensure_translation_pending(journal, ddl_event)?;
                return Err(ApplyBinlogError::DdlBlocked(error));
            }
        };
        let evidence =
            capture_automatic_ddl_evidence(semantic_inventory, journal, ddl_event, event)?;
        (transformation, evidence)
    };
    // A recreated column loses its old values even if the schema does not change.
    let recreates_column = operation
        .and_then(|operation| operation.alter_table_ast)
        .is_some_and(|ast| ast.recreates_column());
    let transformation =
        suppress_target_sql_for_converged_state(transformation, &evidence, recreates_column);
    evidence.transformation_version = transformation.version.to_string();
    evidence.generated_sql = transformation.target_sql.clone();
    journal
        .prepare(ddl_event, &evidence)
        .map_err(ApplyBinlogError::Statement)?;
    #[cfg(feature = "integration-failpoints")]
    trigger_integration_failpoint(
        super::super::IntegrationFailpoint::PrepareFailure,
        "after-journal-prepare",
    );

    let outcome = execute_transformed_ddl(applier.executor(), ddl_event, transformation)?;
    #[cfg(feature = "integration-failpoints")]
    super::super::wait_for_integration_barrier(
        super::super::IntegrationFailpoint::TargetConnectionLoss,
        "after-target-operation-before-journal-applied",
    );
    #[cfg(feature = "integration-failpoints")]
    trigger_integration_failpoint(
        super::super::IntegrationFailpoint::PostDdlPreApplied,
        "after-ddl-before-journal-applied",
    );

    verify_automatic_ddl_postcondition(semantic_inventory, journal, ddl_event, &evidence)?;
    journal
        .mark_applied(ddl_event)
        .map_err(ApplyBinlogError::Statement)?;
    #[cfg(feature = "integration-failpoints")]
    trigger_integration_failpoint(
        super::super::IntegrationFailpoint::AppliedPreCheckpoint,
        "after-journal-applied-before-checkpoint",
    );
    finalize_automatic_ddl_checkpoint(applier.executor(), journal, context, event, ddl_event)?;
    Ok(outcome)
}

fn suppress_target_sql_for_converged_state(
    mut transformation: DdlTransformation,
    evidence: &DdlSemanticEvidence,
    recreates_column: bool,
) -> DdlTransformation {
    if evidence.pre_state == evidence.expected_post_state && !recreates_column {
        transformation.target_sql = None;
    }
    if evidence.transformation_version == SOURCE_ONLY_CTAS_DROP_VERSION {
        transformation.version = SOURCE_ONLY_CTAS_DROP_VERSION;
    }
    transformation
}

fn execute_transformed_ddl(
    executor: &impl TransactionalTargetExecutor,
    ddl_event: &DdlEvent,
    transformation: DdlTransformation,
) -> Result<StructuredEventOutcome, ApplyBinlogError> {
    if let Some(target_sql) = transformation.target_sql {
        executor
            .execute(&SqlStatement {
                sql: target_sql.clone(),
                params: Vec::new(),
            })
            .map_err(|error| {
                ApplyBinlogError::Statement(format!(
                    "failed transformed DDL at {}:{} version={} target_sql={target_sql}: {error}",
                    ddl_event.binlog_file, ddl_event.event_start_position, transformation.version,
                ))
            })?;
    }
    Ok(resolved_ddl_outcome(ddl_event.clone()))
}

pub(super) fn capture_automatic_ddl_evidence<S, J>(
    semantic_inventory: &S,
    journal: &J,
    ddl_event: &DdlEvent,
    event: &BinlogEvent,
) -> Result<DdlSemanticEvidence, ApplyBinlogError>
where
    S: DdlSemanticInventory,
    J: DdlReplayJournal,
{
    let status_variables = match event {
        BinlogEvent::QueryEvent(query) => query.status_variables.as_slice(),
        _ => &[],
    };
    let capture = match plain_drop_table(&ddl_event.raw_sql) {
        Some(table) => capture_plain_drop_with_history(
            semantic_inventory,
            journal,
            ddl_event,
            status_variables,
            &table,
        ),
        None => semantic_inventory.capture_evidence_with_query_context(
            &ddl_event.raw_sql,
            &ddl_event.binlog_file,
            ddl_event.event_end_position,
            status_variables,
        ),
    };
    match capture {
        Ok(evidence) => Ok(evidence),
        Err(error) => {
            ensure_translation_pending(journal, ddl_event)?;
            Err(ApplyBinlogError::DdlBlocked(format!(
                "DDL transformation evidence unavailable at {}:{}: {error}",
                ddl_event.binlog_file, ddl_event.event_start_position
            )))
        }
    }
}

fn capture_plain_drop_with_history(
    inventory: &impl DdlSemanticInventory,
    journal: &impl DdlReplayJournal,
    event: &DdlEvent,
    status_variables: &[u8],
    table: &str,
) -> Result<DdlSemanticEvidence, String> {
    let mut evidence = inventory.capture_plain_drop_evidence(&event.raw_sql, status_variables)?;
    if evidence.pre_state != evidence.expected_post_state {
        return Ok(evidence);
    }
    let create = journal.fetch_source_only_create(event, table)?.ok_or_else(|| {
        format!("table operation source `{table}` is missing without checkpointed source-only CREATE proof")
    })?;
    let mut ast: serde_json::Value = serde_json::from_str(&evidence.canonical_ast)
        .map_err(|error| format!("DROP evidence JSON: {error}"))?;
    ast["source_only_create"] =
        serde_json::to_value(create).map_err(|error| format!("DROP CREATE proof JSON: {error}"))?;
    evidence.canonical_ast =
        serde_json::to_string(&ast).map_err(|error| format!("DROP evidence JSON: {error}"))?;
    evidence.transformation_version = SOURCE_ONLY_CTAS_DROP_VERSION.into();
    Ok(evidence)
}

pub(super) fn capture_replicated_ctas_ddl_evidence<S, J>(
    semantic_inventory: &S,
    journal: &J,
    ddl_event: &DdlEvent,
    event: &BinlogEvent,
) -> Result<DdlSemanticEvidence, ApplyBinlogError>
where
    S: DdlSemanticInventory,
    J: DdlReplayJournal,
{
    let status_variables = match event {
        BinlogEvent::QueryEvent(query) => query.status_variables.as_slice(),
        _ => &[],
    };
    match semantic_inventory.capture_replicated_ctas_evidence(
        &ddl_event.raw_sql,
        &ddl_event.binlog_file,
        ddl_event.event_end_position,
        status_variables,
    ) {
        Ok(evidence) => Ok(evidence),
        Err(error) => {
            ensure_translation_pending(journal, ddl_event)?;
            Err(ApplyBinlogError::DdlBlocked(format!(
                "replicated CTAS transformation evidence unavailable at {}:{}: {error}",
                ddl_event.binlog_file, ddl_event.event_start_position
            )))
        }
    }
}

pub(super) fn verify_automatic_ddl_postcondition<S, J>(
    semantic_inventory: &S,
    journal: &J,
    ddl_event: &DdlEvent,
    evidence: &DdlSemanticEvidence,
) -> Result<(), ApplyBinlogError>
where
    S: DdlSemanticInventory,
    J: DdlReplayJournal,
{
    let observed = semantic_inventory
        .observe_target_state_with_evidence(&ddl_event.raw_sql, evidence)
        .map_err(ApplyBinlogError::Statement)?;
    if observed == evidence.expected_post_state {
        return Ok(());
    }
    journal
        .mark_blocked(ddl_event)
        .map_err(ApplyBinlogError::Statement)?;
    Err(ApplyBinlogError::DdlBlocked(format!(
        "automatic DDL postcondition mismatch at {}:{}",
        ddl_event.binlog_file, ddl_event.event_start_position
    )))
}

pub(super) fn checkpoint_only_automatic_ddl<E, R, C, J>(
    executor: &E,
    journal: &J,
    context: &mut StreamEventContext<'_, R, C>,
    event: &BinlogEvent,
    ddl_event: &DdlEvent,
) -> Result<StructuredEventOutcome, ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    R: TableSchemaResolver,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
{
    println!(
        "cdc_ddl_checkpoint_only file={} start_position={}",
        ddl_event.binlog_file, ddl_event.event_start_position
    );
    finalize_automatic_ddl_checkpoint(executor, journal, context, event, ddl_event)?;
    Ok(resolved_ddl_outcome(ddl_event.clone()))
}

pub(super) fn recover_blocked_automatic_ddl<E, R, C, J, S>(
    executor: &E,
    journal: &J,
    semantic_inventory: &S,
    context: &mut StreamEventContext<'_, R, C>,
    event: &BinlogEvent,
    ddl_event: &DdlEvent,
) -> Result<(), ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let evidence =
        match corrected_blocked_create(executor, journal, semantic_inventory, ddl_event, event)? {
            Some(evidence) => evidence,
            None => {
                verified_blocked_recovery_evidence(journal, semantic_inventory, ddl_event, event)?
            }
        };
    journal
        .recover_blocked(ddl_event, &evidence)
        .map_err(ApplyBinlogError::Statement)?;
    finalize_automatic_ddl_checkpoint(executor, journal, context, event, ddl_event)
}

/// Completes a blocked CREATE TABLE whose recorded SQL MySQL 8 rejected for a UCA-1400
/// collation. CREATE TABLE is atomic, so a target still at the recorded pre-state runs the
/// corrected SQL; a target already at the corrected post-state (restart after that CREATE)
/// only records it.
fn corrected_blocked_create<E, J, S>(
    executor: &E,
    journal: &J,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    event: &BinlogEvent,
) -> Result<Option<DdlSemanticEvidence>, ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let recorded = read_blocked_evidence(journal, ddl_event)?;
    let Some(corrected) = semantic_inventory
        .corrected_blocked_create_evidence(&ddl_event.raw_sql, &recorded)
        .map_err(ApplyBinlogError::DdlBlocked)?
    else {
        return Ok(None);
    };
    validate_source_mode_on_replay(&recorded, event)?;
    let observed = semantic_inventory
        .observe_target_state_with_evidence(&ddl_event.raw_sql, &recorded)
        .map_err(ApplyBinlogError::Statement)?;
    if observed == recorded.pre_state && corrected.expected_post_state != recorded.pre_state {
        let transformation = DdlTransformation {
            version: DDL_TRANSFORMATION_VERSION,
            target_sql: corrected.generated_sql.clone(),
        };
        execute_transformed_ddl(executor, ddl_event, transformation)?;
        let post = semantic_inventory
            .observe_target_state_with_evidence(&ddl_event.raw_sql, &corrected)
            .map_err(ApplyBinlogError::Statement)?;
        if post != corrected.expected_post_state {
            return Err(ApplyBinlogError::DdlBlocked(format!(
                "corrected CREATE TABLE postcondition differs at {}:{}",
                ddl_event.binlog_file, ddl_event.event_start_position
            )));
        }
    } else if observed != corrected.expected_post_state {
        return Err(ApplyBinlogError::DdlBlocked(format!(
            "blocked automatic DDL remains divergent at {}:{}",
            ddl_event.binlog_file, ddl_event.event_start_position
        )));
    }
    Ok(Some(corrected))
}

fn source_sql_mode(
    event: &BinlogEvent,
) -> Result<super::super::query_charset_context::SourceSqlMode, ApplyBinlogError> {
    let BinlogEvent::QueryEvent(query) = event else {
        return Ok(super::super::query_charset_context::SourceSqlMode(None));
    };
    super::super::query_charset_context::decode_query_charset_context(&query.status_variables)
        .map(|context| super::super::query_charset_context::SourceSqlMode(context.sql_mode))
        .map_err(|error| ApplyBinlogError::DdlBlocked(format!("DDL SQL mode context: {error}")))
}

/// Exact events whose recorded translation named a JSON alias CHECK and hit MySQL's
/// schema-wide CHECK name uniqueness (error 3822).
fn is_legacy_json_check_collision_event(sql: &str) -> bool {
    let original =
        include_str!("../../../fixtures/ddl/alter-releases-pages-source-layout.sql").trim();
    let history = original.replace("`releases_pages`", "`releases_pages_history`");
    let contributor_cards =
        include_str!("../../../fixtures/ddl/create-home-feed-contributor-cards.sql").trim();
    sql.trim() == history || sql.trim() == contributor_cards
}

/// The legacy rendering of `sql`: every anonymous JSON alias CHECK named after its column.
fn name_json_alias_checks(sql: &str) -> String {
    const MARKER: &str = "CHECK (JSON_VALID(`";
    let mut named = String::new();
    let mut rest = sql;
    while let Some(start) = rest.find(MARKER) {
        let (head, tail) = rest.split_at(start);
        let Some(end) = tail[MARKER.len()..].find("`))") else {
            break;
        };
        let column = &tail[MARKER.len()..MARKER.len() + end];
        named.push_str(head);
        if head.ends_with(", ") || head.ends_with(", ADD ") {
            named.push_str(&format!("CONSTRAINT `{column}` "));
        }
        let clause_end = MARKER.len() + end + "`))".len();
        named.push_str(&tail[..clause_end]);
        rest = &tail[clause_end..];
    }
    named.push_str(rest);
    named
}

fn corrected_json_alias_sql(
    raw_sql: &str,
    recorded: &DdlSemanticEvidence,
    fresh: &DdlSemanticEvidence,
    replacement: &DdlTransformation,
) -> Result<String, String> {
    if !is_legacy_json_check_collision_event(raw_sql)
        || recorded.transformation_version != replacement.version
        || recorded.pre_state == recorded.expected_post_state
        || recorded.pre_state != fresh.pre_state
        || recorded.expected_post_state != fresh.expected_post_state
        || recorded.canonical_ast != fresh.canonical_ast
    {
        return Err(
            "JSON alias recovery requires exact event and unchanged semantic evidence".into(),
        );
    }
    let corrected = replacement
        .target_sql
        .as_ref()
        .ok_or("JSON alias recovery lacks corrected SQL")?;
    let old = name_json_alias_checks(corrected);
    if old == *corrected || recorded.generated_sql.as_deref() != Some(old.as_str()) {
        return Err("JSON alias recovery requires exact legacy named CHECK collision".into());
    }
    Ok(corrected.clone())
}

fn corrected_json_alias_evidence(
    raw_sql: &str,
    recorded: &DdlSemanticEvidence,
    fresh: &DdlSemanticEvidence,
    replacement: &DdlTransformation,
) -> Result<DdlSemanticEvidence, String> {
    let corrected = corrected_json_alias_sql(raw_sql, recorded, fresh, replacement)?;
    Ok(DdlSemanticEvidence {
        transformation_version: replacement.version.into(),
        generated_sql: Some(corrected),
        ..recorded.clone()
    })
}

fn plan_legacy_json_alias_recovery<S: DdlSemanticInventory>(
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    recorded: &DdlSemanticEvidence,
    replacement: &DdlTransformation,
    observed: &str,
) -> Result<(DdlSemanticEvidence, bool), ApplyBinlogError> {
    if observed == recorded.expected_post_state {
        let updated =
            corrected_json_alias_evidence(&ddl_event.raw_sql, recorded, recorded, replacement)
                .map_err(ApplyBinlogError::Statement)?;
        return Ok((updated, false));
    }
    if observed != recorded.pre_state {
        return Err(ApplyBinlogError::DdlBlocked(format!(
            "legacy JSON alias replay target diverged at {}:{}",
            ddl_event.binlog_file, ddl_event.event_start_position
        )));
    }
    let fresh = semantic_inventory
        .capture_evidence(
            &ddl_event.raw_sql,
            &ddl_event.binlog_file,
            ddl_event.event_end_position,
        )
        .map_err(ApplyBinlogError::Statement)?;
    let updated = corrected_json_alias_evidence(&ddl_event.raw_sql, recorded, &fresh, replacement)
        .map_err(ApplyBinlogError::Statement)?;
    Ok((updated, true))
}

fn verify_corrected_json_alias_postcondition<S: DdlSemanticInventory>(
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    evidence: &DdlSemanticEvidence,
) -> Result<(), ApplyBinlogError> {
    let post = semantic_inventory
        .observe_target_state(&ddl_event.raw_sql)
        .map_err(ApplyBinlogError::Statement)?;
    if post != evidence.expected_post_state {
        return Err(ApplyBinlogError::DdlBlocked(format!(
            "corrected JSON alias postcondition differs at {}:{}",
            ddl_event.binlog_file, ddl_event.event_start_position
        )));
    }
    Ok(())
}

fn execute_corrected_json_alias<E: TransactionalTargetExecutor, S: DdlSemanticInventory>(
    executor: &E,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    evidence: &DdlSemanticEvidence,
) -> Result<(), ApplyBinlogError> {
    let corrected = evidence.generated_sql.as_ref().ok_or_else(|| {
        ApplyBinlogError::Statement("corrected JSON alias evidence lacks SQL".into())
    })?;
    executor
        .execute(&SqlStatement {
            sql: corrected.clone(),
            params: Vec::new(),
        })
        .map_err(|error| {
            ApplyBinlogError::Statement(format!(
                "corrected JSON alias DDL failed at {}:{} target_sql={corrected}: {error}",
                ddl_event.binlog_file, ddl_event.event_start_position
            ))
        })?;
    #[cfg(feature = "integration-failpoints")]
    trigger_integration_failpoint(
        super::super::IntegrationFailpoint::PostDdlPreApplied,
        "after-ddl-before-journal-applied",
    );
    verify_corrected_json_alias_postcondition(semantic_inventory, ddl_event, evidence)
}

fn load_legacy_json_alias_recovery_plan<J: DdlReplayJournal, S: DdlSemanticInventory>(
    journal: &J,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
) -> Result<(DdlSemanticEvidence, bool), ApplyBinlogError> {
    let recorded = read_blocked_evidence(journal, ddl_event)?;
    let replacement = semantic_inventory
        .transform_sql(&ddl_event.raw_sql)
        .map_err(ApplyBinlogError::Statement)?;
    let observed = semantic_inventory
        .observe_target_state(&ddl_event.raw_sql)
        .map_err(ApplyBinlogError::Statement)?;
    plan_legacy_json_alias_recovery(
        semantic_inventory,
        ddl_event,
        &recorded,
        &replacement,
        &observed,
    )
}

fn recover_legacy_json_alias<E, R, C, J, S>(
    executor: &E,
    journal: &J,
    semantic_inventory: &S,
    context: &mut StreamEventContext<'_, R, C>,
    event: &BinlogEvent,
    ddl_event: &DdlEvent,
    status: DdlReplayStatus,
) -> Result<bool, ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    if !is_legacy_json_check_collision_event(&ddl_event.raw_sql) {
        return Ok(false);
    }
    let (updated, execute) =
        load_legacy_json_alias_recovery_plan(journal, semantic_inventory, ddl_event)?;
    if !execute && status == DdlReplayStatus::Prepared {
        return Ok(false);
    }
    if status == DdlReplayStatus::Prepared {
        journal
            .mark_blocked(ddl_event)
            .map_err(ApplyBinlogError::Statement)?;
    }
    if execute {
        execute_corrected_json_alias(executor, semantic_inventory, ddl_event, &updated)?;
    }
    journal
        .recover_blocked(ddl_event, &updated)
        .map_err(ApplyBinlogError::Statement)?;
    finalize_automatic_ddl_checkpoint(executor, journal, context, event, ddl_event)?;
    Ok(true)
}

fn verified_blocked_recovery_evidence<J, S>(
    journal: &J,
    semantic_inventory: &S,
    ddl_event: &DdlEvent,
    event: &BinlogEvent,
) -> Result<DdlSemanticEvidence, ApplyBinlogError>
where
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let mut evidence = read_blocked_evidence(journal, ddl_event)?;
    validate_source_mode_on_replay(&evidence, event)?;
    let expected = semantic_inventory
        .expected_target_state_with_evidence(&ddl_event.raw_sql, &evidence)
        .map_err(ApplyBinlogError::Statement)?;
    let observed = semantic_inventory
        .observe_target_state_with_evidence(&ddl_event.raw_sql, &evidence)
        .map_err(ApplyBinlogError::Statement)?;
    if observed != expected {
        return Err(ApplyBinlogError::DdlBlocked(format!(
            "blocked automatic DDL remains divergent at {}:{}",
            ddl_event.binlog_file, ddl_event.event_start_position
        )));
    }
    evidence.expected_post_state = expected;
    Ok(evidence)
}

fn validate_source_mode_on_replay(
    evidence: &DdlSemanticEvidence,
    event: &BinlogEvent,
) -> Result<(), ApplyBinlogError> {
    let status = match event {
        BinlogEvent::QueryEvent(query) => query.status_variables.as_slice(),
        _ => &[],
    };
    super::super::ddl_semantics::validate_replayed_source_mode(evidence, status)
        .map_err(ApplyBinlogError::DdlBlocked)
}

fn read_blocked_evidence(
    journal: &impl DdlReplayJournal,
    ddl_event: &DdlEvent,
) -> Result<DdlSemanticEvidence, ApplyBinlogError> {
    journal
        .read_evidence(ddl_event)
        .map_err(ApplyBinlogError::Statement)?
        .ok_or_else(|| {
            ApplyBinlogError::Statement(format!(
                "blocked automatic DDL lacks evidence at {}:{}",
                ddl_event.binlog_file, ddl_event.event_start_position
            ))
        })
}

pub(super) fn reconcile_prepared_automatic_ddl<E, R, C, J, S>(
    executor: &E,
    journal: &J,
    semantic_inventory: &S,
    context: &mut StreamEventContext<'_, R, C>,
    event: &BinlogEvent,
    ddl_event: &DdlEvent,
) -> Result<(), ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
    S: DdlSemanticInventory,
{
    let evidence = journal
        .read_evidence(ddl_event)
        .map_err(ApplyBinlogError::Statement)?
        .ok_or_else(|| {
            ApplyBinlogError::Statement(format!(
                "prepared automatic DDL lacks immutable evidence at {}:{}",
                ddl_event.binlog_file, ddl_event.event_start_position
            ))
        })?;
    validate_source_mode_on_replay(&evidence, event)?;
    let observed = semantic_inventory
        .observe_target_state_with_evidence(&ddl_event.raw_sql, &evidence)
        .map_err(ApplyBinlogError::Statement)?;
    let reconciliation = if prepared_source_only_drop_is_unchanged(&evidence, &observed) {
        PreparedReconciliation::ProvenApplied
    } else {
        reconcile_prepared(&evidence, &observed)
    };
    match reconciliation {
        PreparedReconciliation::ProvenApplied => {
            println!(
                "cdc_ddl_reconcile_prepared outcome=proven_applied file={} start_position={}",
                ddl_event.binlog_file, ddl_event.event_start_position
            );
            journal
                .mark_applied(ddl_event)
                .map_err(ApplyBinlogError::Statement)?
        }
        PreparedReconciliation::Blocked => {
            journal
                .mark_blocked(ddl_event)
                .map_err(ApplyBinlogError::Statement)?;
            return Err(ApplyBinlogError::DdlBlocked(format!(
                "automatic DDL semantic reconciliation blocked at {}:{}: {}",
                ddl_event.binlog_file,
                ddl_event.event_start_position,
                prepared_reconciliation_block_reason(&evidence, &observed),
            )));
        }
    }
    finalize_automatic_ddl_checkpoint(executor, journal, context, event, ddl_event)
}

fn prepared_source_only_drop_is_unchanged(evidence: &DdlSemanticEvidence, observed: &str) -> bool {
    let recorded_no_op =
        evidence.generated_sql.is_none() && evidence.pre_state == evidence.expected_post_state;
    evidence.transformation_version == SOURCE_ONLY_CTAS_DROP_VERSION
        && recorded_no_op
        && observed == evidence.expected_post_state
}

pub(super) fn automatically_handled_ddl_event<'a>(
    source_identity: &str,
    current_file: &str,
    header: &EventHeader,
    event: &'a BinlogEvent,
    state: &StructuredEventState,
) -> Option<(&'a mysql_cdc::events::query_event::QueryEvent, DdlEvent)> {
    let BinlogEvent::QueryEvent(query) = event else {
        return None;
    };
    let supports_source_only_procedure =
        supports_source_only_release_move_procedure_create(&query.sql_statement);
    automatically_handled_ddl_event_with_source_only_support(
        source_identity,
        current_file,
        header,
        event,
        state,
        supports_source_only_procedure,
    )
}

pub(super) fn automatically_handled_ddl_event_with_source_only_support<'a>(
    source_identity: &str,
    current_file: &str,
    header: &EventHeader,
    event: &'a BinlogEvent,
    state: &StructuredEventState,
    supports_source_only_procedure: bool,
) -> Option<(&'a mysql_cdc::events::query_event::QueryEvent, DdlEvent)> {
    let BinlogEvent::QueryEvent(query) = event else {
        return None;
    };
    let source_mode =
        super::super::query_charset_context::decode_query_charset_context(&query.status_variables)
            .ok()
            .map(|context| super::super::query_charset_context::SourceSqlMode(context.sql_mode));
    let supports_transformation = source_mode.is_some_and(|mode| {
        supports_ddl_transformation(&query.sql_statement, supports_source_only_procedure, mode)
    });
    let supported_by_runtime = supports_transformation
        || (crate::statement::is_automatically_handled_schema_change(&query.sql_statement)
            && source_mode
                .is_some_and(|mode| supports_automatic_ddl_operation(&query.sql_statement, mode)));
    let contains_disallowed_qualification = !supports_source_only_procedure
        && source_mode
            .and_then(|mode| mode.no_backslash_escapes().ok())
            .map_or_else(
                || {
                    query.sql_statement.contains('\\')
                        || query_contains_qualified_identifier(&query.sql_statement)
                },
                |no_escapes| {
                    query_contains_qualified_identifier_with_mode(&query.sql_statement, no_escapes)
                },
            );
    let can_handle_automatically = state.should_apply_schema(&query.database_name)
        && !contains_disallowed_qualification
        && supported_by_runtime;
    if !can_handle_automatically {
        return None;
    }
    Some((
        query,
        ddl_event(source_identity, current_file, header, query),
    ))
}

fn supports_ddl_transformation(
    source_sql: &str,
    supports_source_only_procedure: bool,
    mode: super::super::query_charset_context::SourceSqlMode,
) -> bool {
    supports_assistant_reply_reports_create(source_sql)
        || super::super::ddl_semantics::parse_fixture_create_table_with_mode(source_sql, mode)
            .is_ok()
        || super::super::ddl_semantics::supports_production_alter_table_with_mode(source_sql, mode)
        || supports_source_only_procedure
        || supports_drop_procedure(source_sql)
        || supports_drop_trigger_if_exists(source_sql)
        || supports_drop_columns_if_exists(source_sql)
        || supports_rename_columns_if_exists(source_sql)
        || super::super::ddl_semantics::parse_ddl_operation_with_mode(source_sql, mode)
            .is_ok_and(|operation| operation.table_operation_ast.is_some())
}

fn supports_automatic_ddl_operation(
    source_sql: &str,
    mode: super::super::query_charset_context::SourceSqlMode,
) -> bool {
    super::super::ddl_semantics::parse_ddl_operation_with_mode(source_sql, mode)
        .ok()
        .is_some_and(|operation| {
            if operation.family == DdlFamily::Index {
                supports_automatic_index_ddl(source_sql)
            } else {
                supports_automatic_semantic_recovery(&operation)
            }
        })
}

pub(super) fn manual_ddl_event<'a>(
    source_identity: &str,
    current_file: &str,
    header: &EventHeader,
    event: &'a BinlogEvent,
    state: &StructuredEventState,
) -> Option<(&'a mysql_cdc::events::query_event::QueryEvent, DdlEvent)> {
    let query = source_schema_ddl_query(state, event)?;
    if automatically_handled_ddl_event(source_identity, current_file, header, event, state)
        .is_some()
    {
        return None;
    }
    Some((
        query,
        ddl_event(source_identity, current_file, header, query),
    ))
}

fn source_schema_ddl_query<'a>(
    state: &StructuredEventState,
    event: &'a BinlogEvent,
) -> Option<&'a mysql_cdc::events::query_event::QueryEvent> {
    let BinlogEvent::QueryEvent(query) = event else {
        return None;
    };
    if !crate::statement::is_schema_changing_statement(&query.sql_statement) {
        return None;
    }
    let no_escapes =
        super::super::query_charset_context::decode_query_charset_context(&query.status_variables)
            .ok()
            .and_then(|context| {
                super::super::query_charset_context::SourceSqlMode(context.sql_mode)
                    .no_backslash_escapes()
                    .ok()
            });
    let may_target_source_schema = state.should_apply_schema(&query.database_name)
        || query.database_name.is_empty()
        || (no_escapes.is_none() && query.sql_statement.contains('\\'))
        || state.source_database.as_deref().is_some_and(|schema| {
            query_references_schema_with_mode(
                &query.sql_statement,
                schema,
                no_escapes.unwrap_or(false),
            )
        });
    may_target_source_schema.then_some(query)
}

pub(super) fn resolved_ddl_outcome(event: DdlEvent) -> StructuredEventOutcome {
    StructuredEventOutcome {
        policy: EventPolicy::CommitTransaction,
        resume_coordinate: Some(BinlogCoordinate {
            file: event.binlog_file,
            position: event.event_end_position,
        }),
    }
}

pub(super) fn ddl_event(
    source_identity: &str,
    current_file: &str,
    header: &EventHeader,
    query: &mysql_cdc::events::query_event::QueryEvent,
) -> DdlEvent {
    ddl_event_with_end(
        source_identity,
        current_file,
        header,
        query,
        header.next_event_position,
    )
}

pub(super) fn ddl_event_with_end(
    source_identity: &str,
    current_file: &str,
    header: &EventHeader,
    query: &mysql_cdc::events::query_event::QueryEvent,
    end: u32,
) -> DdlEvent {
    let event_end_position = u64::from(end);
    let event_start_position = event_end_position.saturating_sub(u64::from(header.event_length));
    DdlEvent {
        source_identity: format!("{source_identity}#server-id={}", header.server_id),
        source_server_id: header.server_id,
        binlog_file: current_file.to_string(),
        event_start_position,
        event_end_position,
        schema_name: query.database_name.clone(),
        raw_sql: query.sql_statement.clone(),
    }
}

pub(super) fn finalize_automatic_ddl_checkpoint<E, R, C, J>(
    executor: &E,
    journal: &J,
    context: &mut StreamEventContext<'_, R, C>,
    event: &BinlogEvent,
    ddl_event: &DdlEvent,
) -> Result<(), ApplyBinlogError>
where
    E: TransactionalTargetExecutor,
    C: StreamCheckpointStore,
    J: DdlReplayJournal,
{
    let coordinate = BinlogCoordinate {
        file: ddl_event.binlog_file.clone(),
        position: ddl_event.event_end_position,
    };
    ensure_resolved_ddl_checkpoint_advances(context.checkpoint_store, &coordinate)?;
    let (Some(checkpoint_table), Some(checkpoint_name)) = (
        context.transaction_checkpoint_table,
        context.transaction_checkpoint_name,
    ) else {
        return Err(ApplyBinlogError::Checkpoint(
            "automatic DDL requires target-transaction checkpoint storage".to_string(),
        ));
    };
    let checkpoint = crate::live::reconnect::coordinate_checkpoint(&coordinate, event_name(event));

    executor
        .begin_transaction()
        .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
    let result = (|| {
        let current = executor
            .load_transaction_checkpoint_for_update(checkpoint_table, checkpoint_name)
            .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
        ensure_automatic_ddl_checkpoint_predecessor(current.as_ref(), ddl_event)?;
        let transition = journal
            .checkpoint_transition_statement(ddl_event)
            .map_err(ApplyBinlogError::Statement)?;
        executor
            .execute(&transition)
            .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
        #[cfg(feature = "integration-failpoints")]
        trigger_integration_failpoint(
            super::super::IntegrationFailpoint::CheckpointTransaction,
            "after-journal-checkpoint-cas-before-checkpoint-write",
        );
        executor
            .save_transaction_checkpoint(checkpoint_table, checkpoint_name, &checkpoint)
            .map_err(|error| ApplyBinlogError::Target(error.to_string()))?;
        executor
            .commit_transaction()
            .map_err(|error| ApplyBinlogError::Target(error.to_string()))
    })();
    if let Err(error) = result {
        executor
            .rollback_transaction()
            .map_err(|rollback| ApplyBinlogError::Target(rollback.to_string()))?;
        return Err(error);
    }
    *context.current_file = coordinate.file;
    Ok(())
}

pub(super) fn ensure_automatic_ddl_checkpoint_predecessor(
    current: Option<&crate::checkpoint::Checkpoint>,
    event: &DdlEvent,
) -> Result<(), ApplyBinlogError> {
    let Some(current) = current else {
        return Err(ApplyBinlogError::Checkpoint(format!(
            "automatic DDL checkpoint predecessor mismatch at {}:{}: checkpoint row is missing",
            event.binlog_file, event.event_start_position
        )));
    };
    let current_is_before_event = current.source_file < event.binlog_file
        || (current.source_file == event.binlog_file
            && current.source_position <= event.event_start_position);
    if current_is_before_event {
        return Ok(());
    }
    Err(ApplyBinlogError::Checkpoint(format!(
        "automatic DDL checkpoint predecessor mismatch: expected at or before {}:{} but locked {}:{}",
        event.binlog_file, event.event_start_position, current.source_file, current.source_position
    )))
}

pub(super) fn ensure_resolved_ddl_checkpoint_advances(
    checkpoint_store: Option<&impl StreamCheckpointStore>,
    next: &BinlogCoordinate,
) -> Result<(), ApplyBinlogError> {
    let Some(store) = checkpoint_store else {
        return Ok(());
    };
    let current = store.load_checkpoint()?;
    ensure_coordinate_advances(current.as_ref(), next)
}

pub(super) fn ensure_coordinate_advances(
    current: Option<&crate::checkpoint::Checkpoint>,
    next: &BinlogCoordinate,
) -> Result<(), ApplyBinlogError> {
    let Some(current) = current else {
        return Ok(());
    };
    let current_coordinate = BinlogCoordinate {
        file: current.source_file.clone(),
        position: current.source_position,
    };
    if binlog_coordinate_is_before(next, &current_coordinate) {
        return Err(ApplyBinlogError::Checkpoint(format!(
            "refusing checkpoint regression from {}:{} to {}:{}",
            current_coordinate.file, current_coordinate.position, next.file, next.position
        )));
    }
    Ok(())
}

pub(super) fn binlog_coordinate_is_before(
    left: &BinlogCoordinate,
    right: &BinlogCoordinate,
) -> bool {
    left.file < right.file || (left.file == right.file && left.position < right.position)
}

pub(super) fn lock_validate_and_save_checkpoint(
    executor: &impl TransactionalTargetExecutor,
    table: &str,
    checkpoint_name: &str,
    checkpoint: &crate::checkpoint::Checkpoint,
) -> Result<(), ApplyBinlogError> {
    let current = executor
        .load_transaction_checkpoint_for_update(table, checkpoint_name)
        .map_err(|error| ApplyBinlogError::Target(error.to_string()))?
        .ok_or_else(|| {
            ApplyBinlogError::Checkpoint(format!(
                "required source-scoped checkpoint `{checkpoint_name}` disappeared during target transaction"
            ))
        })?;
    let next = BinlogCoordinate {
        file: checkpoint.source_file.clone(),
        position: checkpoint.source_position,
    };
    ensure_coordinate_advances(Some(&current), &next)?;
    executor
        .save_transaction_checkpoint(table, checkpoint_name, checkpoint)
        .map_err(|error| ApplyBinlogError::Target(error.to_string()))
}

#[cfg(test)]
mod json_alias_retry_tests {
    use super::*;

    fn recorded() -> DdlSemanticEvidence {
        DdlSemanticEvidence {
            transformation_version: DDL_TRANSFORMATION_VERSION.into(),
            generated_sql: Some("ALTER TABLE `releases_pages_history` ADD COLUMN `source_layout` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL DEFAULT NULL AFTER `comic_asset_id`, ADD CONSTRAINT `source_layout` CHECK (JSON_VALID(`source_layout`))".into()),
            canonical_ast: "typed-json-add".into(),
            pre_state: "before".into(),
            expected_post_state: "after".into(),
        }
    }

    #[test]
    fn json_alias_retry_requires_exact_legacy_sql_and_immutable_semantics() {
        let raw = include_str!("../../../fixtures/ddl/alter-releases-pages-source-layout.sql")
            .replace("`releases_pages`", "`releases_pages_history`");
        let old = recorded();
        let fresh = old.clone();
        let replacement = DdlTransformation {
            version: DDL_TRANSFORMATION_VERSION,
            target_sql: Some(
                old.generated_sql
                    .as_ref()
                    .unwrap()
                    .replace(", ADD CONSTRAINT `source_layout` CHECK", ", ADD CHECK"),
            ),
        };
        let corrected = replacement.target_sql.clone();
        let recovered = corrected_json_alias_evidence(&raw, &old, &fresh, &replacement)
            .expect("corrected journal evidence");
        assert_eq!(recovered.generated_sql, corrected);
        assert_eq!(recovered.pre_state, old.pre_state);
        assert_eq!(recovered.expected_post_state, old.expected_post_state);
        assert_eq!(recovered.canonical_ast, old.canonical_ast);
        let mut drift = fresh.clone();
        drift.expected_post_state = "other".into();
        assert!(corrected_json_alias_sql(&raw, &old, &drift, &replacement).is_err());
        drift = fresh.clone();
        drift.pre_state = "other".into();
        assert!(corrected_json_alias_sql(&raw, &old, &drift, &replacement).is_err());
        drift = fresh.clone();
        drift.canonical_ast = "other".into();
        assert!(corrected_json_alias_sql(&raw, &old, &drift, &replacement).is_err());
        let mut unrelated = old.clone();
        unrelated.generated_sql = Some("ALTER TABLE x ADD COLUMN y INT".into());
        assert!(corrected_json_alias_sql(&raw, &unrelated, &fresh, &replacement).is_err());
        assert!(
            corrected_json_alias_sql(
                include_str!("../../../fixtures/ddl/alter-releases-pages-source-layout.sql"),
                &old,
                &fresh,
                &replacement,
            )
            .is_err()
        );
        assert!(
            corrected_json_alias_sql(
                &raw.replace("releases_pages_history", "other"),
                &old,
                &fresh,
                &replacement
            )
            .is_err()
        );
    }

    #[test]
    fn contributor_cards_retry_replaces_recorded_named_json_checks() {
        let raw = include_str!("../../../fixtures/ddl/create-home-feed-contributor-cards.sql");
        let legacy = include_str!(
            "../../../fixtures/ddl/create-home-feed-contributor-cards.legacy-generated.sql"
        );
        let old = DdlSemanticEvidence {
            generated_sql: Some(legacy.into()),
            ..recorded()
        };
        let replacement = crate::live::ddl_semantics::translate_ddl(raw, &[])
            .expect("contributor cards CREATE translates");
        let corrected = replacement.target_sql.clone().unwrap();
        assert!(corrected.contains(", CHECK (JSON_VALID(`assistant_prompts`))"));
        assert!(!corrected.contains("CONSTRAINT `assistant_prompts`"));
        let recovered = corrected_json_alias_evidence(raw, &old, &old, &replacement)
            .expect("corrected contributor cards evidence");
        assert_eq!(recovered.generated_sql.as_deref(), Some(corrected.as_str()));
        let mut unrelated = old.clone();
        unrelated.generated_sql = Some(legacy.replace("VARCHAR(255)", "VARCHAR(254)"));
        assert!(corrected_json_alias_sql(raw, &unrelated, &old, &replacement).is_err());
        assert!(
            corrected_json_alias_sql(
                &raw.replace("VARCHAR(80)", "VARCHAR(81)"),
                &old,
                &old,
                &replacement
            )
            .is_err()
        );
    }
}
