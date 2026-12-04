use super::schema::{
    JournalRuntimeContract, journal_schema_and_table, query_journal_columns,
    query_journal_constraints, query_journal_keys, query_journal_status_checks,
    query_journal_trigger_inventory, validate_journal_runtime_contract,
};
use super::source_only_drop::{SourceOnlyCreateProof, query_source_only_create};
use super::{
    DdlEvent, DdlReplayStatus, DdlSemanticEvidence, JournalBarrier, SqlStatement,
    TargetMySqlConfig, mysql_error, target_opts, target_session_init_command,
};
use crate::mysql_support::{quote_identifier_path, quote_sql_literal};
use mysql::Conn;
use mysql::prelude::Queryable;

pub trait DdlReplayJournal {
    fn ensure(&self) -> Result<(), String>;
    fn earliest_barrier(&self, source_identity: &str) -> Result<Option<JournalBarrier>, String>;
    fn read_status(&self, event: &DdlEvent) -> Result<Option<DdlReplayStatus>, String>;
    fn account_event_identity(
        &self,
        event: DdlEvent,
        fingerprint: &str,
    ) -> Result<DdlEvent, String>;
    fn read_evidence(&self, event: &DdlEvent) -> Result<Option<DdlSemanticEvidence>, String>;
    fn fetch_source_only_create(
        &self,
        drop: &DdlEvent,
        table: &str,
    ) -> Result<Option<SourceOnlyCreateProof>, String>;
    fn record_translation_pending(&self, event: &DdlEvent) -> Result<(), String>;
    fn prepare(&self, event: &DdlEvent, evidence: &DdlSemanticEvidence) -> Result<(), String>;
    fn mark_applied(&self, event: &DdlEvent) -> Result<(), String>;
    fn recover_blocked(
        &self,
        event: &DdlEvent,
        evidence: &DdlSemanticEvidence,
    ) -> Result<(), String>;
    fn mark_blocked(&self, event: &DdlEvent) -> Result<(), String>;
    fn checkpoint_transition_statement(&self, event: &DdlEvent) -> Result<SqlStatement, String>;
}

const RECOVERY_TABLE: &str = "cdc.stream_recovery_records";

pub struct MySqlDdlReplayJournal {
    target: TargetMySqlConfig,
    table: String,
}

impl MySqlDdlReplayJournal {
    pub fn new(target: &TargetMySqlConfig, table: String) -> Self {
        Self {
            target: target.clone(),
            table,
        }
    }

    fn connect(&self) -> Result<Conn, String> {
        let mut connection = Conn::new(target_opts(&self.target)?).map_err(mysql_error)?;
        connection
            .query_drop(target_session_init_command())
            .map_err(mysql_error)?;
        Ok(connection)
    }

    pub(crate) fn source_only_pending_transitions(
        &self,
        event: &DdlEvent,
        evidence: &DdlSemanticEvidence,
    ) -> [String; 3] {
        let prepare = build_promote_translation_sql(&self.table, event, evidence);
        let apply = build_transition_sql(
            &self.table,
            event,
            DdlReplayStatus::Prepared,
            DdlReplayStatus::Applied,
        );
        let checkpoint = build_transition_sql(
            &self.table,
            event,
            DdlReplayStatus::Applied,
            DdlReplayStatus::Checkpointed,
        );
        [prepare, apply, checkpoint]
    }

    pub(crate) fn source_only_barriers_for_update(
        &self,
        source_identity: &str,
        file: &str,
        xid_end: u64,
    ) -> String {
        let journal = quote_identifier_path(&self.table);
        let active = active_barrier_predicate(RECOVERY_TABLE, source_identity);
        let file = quote_sql_literal(file);
        format!(
            "SELECT journal.source_identity,journal.binlog_file,journal.event_start_position,journal.event_end_position,journal.status FROM {journal} journal WHERE {active} AND (journal.binlog_file<{file} OR (journal.binlog_file={file} AND journal.event_start_position<{xid_end})) ORDER BY journal.binlog_file,journal.event_start_position FOR UPDATE"
        )
    }

    fn ensure_recovery_table(&self, connection: &mut Conn) -> Result<(), String> {
        let sql = format!(
            "SELECT recovery_id FROM {} LIMIT 0",
            quote_identifier_path(RECOVERY_TABLE)
        );
        connection.query_drop(sql).map_err(|error| {
            format!(
                "stream recovery table is unavailable: {}",
                mysql_error(error)
            )
        })
    }

    fn transition(
        &self,
        event: &DdlEvent,
        from: DdlReplayStatus,
        to: DdlReplayStatus,
    ) -> Result<(), String> {
        allowed_journal_transition(from, to)?;
        let mut connection = self.connect()?;
        connection
            .query_drop(build_transition_sql(&self.table, event, from, to))
            .map_err(mysql_error)?;
        ensure_one_transition(&connection, event, from, to)
    }
}

impl DdlReplayJournal for MySqlDdlReplayJournal {
    fn ensure(&self) -> Result<(), String> {
        let mut conn = self.connect()?;
        let (schema, table) = journal_schema_and_table(&self.table, &self.target.database);
        let columns = query_journal_columns(&mut conn, schema, table)?;
        let keys = query_journal_keys(&mut conn, schema, table)?;
        let constraints = query_journal_constraints(&mut conn, schema, table)?;
        let checks = query_journal_status_checks(&mut conn, schema, table)?;
        let triggers = query_journal_trigger_inventory(&mut conn, &self.table)?;
        self.ensure_recovery_table(&mut conn)?;
        validate_journal_runtime_contract(JournalRuntimeContract {
            expected_schema: schema,
            expected_table: table,
            columns: &columns,
            keys: &keys,
            constraints: &constraints,
            checks: &checks,
            triggers: &triggers,
        })
    }

    fn earliest_barrier(&self, source_identity: &str) -> Result<Option<JournalBarrier>, String> {
        let row = self
            .connect()?
            .query_first::<(String, u64, String), _>(build_barrier_select_sql(
                &self.table,
                RECOVERY_TABLE,
                source_identity,
            ))
            .map_err(mysql_error)?;
        row.map(parse_barrier).transpose()
    }

    fn read_status(&self, event: &DdlEvent) -> Result<Option<DdlReplayStatus>, String> {
        let row = self
            .connect()?
            .query_first::<JournalRow, _>(build_status_select_sql(&self.table, event))
            .map_err(mysql_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        validate_journal_event_identity(event, &row, "status")?;
        parse_status(&row.1).map(Some)
    }

    fn account_event_identity(
        &self,
        mut event: DdlEvent,
        fingerprint: &str,
    ) -> Result<DdlEvent, String> {
        let row = self
            .connect()?
            .query_first::<JournalRow, _>(build_status_select_sql(&self.table, &event))
            .map_err(mysql_error)?;
        if let Some(row) = row {
            if row.2 == event.raw_sql {
                validate_journal_event_identity(&event, &row, "account identity")?;
                return Ok(event);
            }
            event.raw_sql = fingerprint.to_owned();
            validate_journal_event_identity(&event, &row, "account identity")?;
        } else {
            event.raw_sql = fingerprint.to_owned();
        }
        Ok(event)
    }

    fn read_evidence(&self, event: &DdlEvent) -> Result<Option<DdlSemanticEvidence>, String> {
        let row = self
            .connect()?
            .query_first::<JournalRow, _>(build_status_select_sql(&self.table, event))
            .map_err(mysql_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        validate_journal_event_identity(event, &row, "evidence")?;
        Ok(Some(DdlSemanticEvidence {
            transformation_version: row.5,
            generated_sql: row.6,
            canonical_ast: row.7,
            pre_state: row.8,
            expected_post_state: row.9,
        }))
    }

    fn fetch_source_only_create(
        &self,
        drop: &DdlEvent,
        table: &str,
    ) -> Result<Option<SourceOnlyCreateProof>, String> {
        query_source_only_create(&mut self.connect()?, &self.table, drop, table)
    }

    fn record_translation_pending(&self, event: &DdlEvent) -> Result<(), String> {
        let mut connection = self.connect()?;
        connection
            .query_drop(build_translation_pending_sql(&self.table, event))
            .map_err(mysql_error)?;
        ensure_one_write(&connection, event, "translation-pending DDL journal insert")
    }

    fn prepare(&self, event: &DdlEvent, evidence: &DdlSemanticEvidence) -> Result<(), String> {
        let status = self.read_status(event)?;
        let sql = if status == Some(DdlReplayStatus::TranslationPending) {
            build_promote_translation_sql(&self.table, event, evidence)
        } else {
            build_prepare_sql(&self.table, event, evidence)
        };
        let mut connection = self.connect()?;
        connection.query_drop(sql).map_err(mysql_error)?;
        ensure_one_write(&connection, event, "automatic DDL journal prepare")
    }

    fn mark_applied(&self, event: &DdlEvent) -> Result<(), String> {
        self.transition(event, DdlReplayStatus::Prepared, DdlReplayStatus::Applied)
    }

    fn recover_blocked(
        &self,
        event: &DdlEvent,
        evidence: &DdlSemanticEvidence,
    ) -> Result<(), String> {
        let mut connection = self.connect()?;
        connection
            .query_drop(build_recover_blocked_sql(&self.table, event, evidence))
            .map_err(mysql_error)?;
        ensure_one_write(&connection, event, "blocked automatic DDL recovery")
    }

    fn mark_blocked(&self, event: &DdlEvent) -> Result<(), String> {
        self.transition(event, DdlReplayStatus::Prepared, DdlReplayStatus::Blocked)
    }

    fn checkpoint_transition_statement(&self, event: &DdlEvent) -> Result<SqlStatement, String> {
        Ok(SqlStatement {
            sql: build_transition_sql(
                &self.table,
                event,
                DdlReplayStatus::Applied,
                DdlReplayStatus::Checkpointed,
            ),
            params: Vec::new(),
        })
    }
}

fn ensure_one_write(connection: &Conn, event: &DdlEvent, operation: &str) -> Result<(), String> {
    if connection.affected_rows() == 1 {
        Ok(())
    } else {
        Err(format!(
            "{operation} did not update exactly one row at {}:{}",
            event.binlog_file, event.event_start_position
        ))
    }
}

fn ensure_one_transition(
    connection: &Conn,
    event: &DdlEvent,
    from: DdlReplayStatus,
    to: DdlReplayStatus,
) -> Result<(), String> {
    if connection.affected_rows() == 1 {
        Ok(())
    } else {
        Err(format!(
            "automatic DDL journal transition {} -> {} did not update exactly one row at {}:{}",
            from.as_str(),
            to.as_str(),
            event.binlog_file,
            event.event_start_position
        ))
    }
}

fn allowed_journal_transition(from: DdlReplayStatus, to: DdlReplayStatus) -> Result<(), String> {
    match (from, to) {
        (DdlReplayStatus::Prepared, DdlReplayStatus::Applied)
        | (DdlReplayStatus::Prepared, DdlReplayStatus::Blocked)
        | (DdlReplayStatus::Applied, DdlReplayStatus::Checkpointed) => Ok(()),
        _ => Err(format!(
            "invalid DDL replay journal transition {}->{}",
            from.as_str(),
            to.as_str()
        )),
    }
}

type JournalRow = (
    u32,
    String,
    String,
    u64,
    String,
    String,
    Option<String>,
    String,
    String,
    String,
    String,
    String,
);

fn validate_journal_event_identity(
    event: &DdlEvent,
    row: &JournalRow,
    evidence_kind: &str,
) -> Result<(), String> {
    let mismatches = identity_mismatches(event, row);
    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "automatic DDL journal {evidence_kind} identity mismatch at {}:{}: {}",
            event.binlog_file,
            event.event_start_position,
            mismatches.join(", "),
        ))
    }
}

fn identity_mismatches(event: &DdlEvent, row: &JournalRow) -> Vec<&'static str> {
    let mut mismatches = Vec::new();
    if row.0 != event.source_server_id {
        mismatches.push("source_server_id");
    }
    if row.4 != event.schema_name {
        mismatches.push("schema_name");
    }
    if row.2 != event.raw_sql {
        mismatches.push("raw_sql");
    }
    if row.3 != event.event_end_position {
        mismatches.push("event_end_position");
    }
    if row.10 != event.source_identity {
        mismatches.push("source_identity");
    }
    if row.11 != event.binlog_file {
        mismatches.push("binlog_file");
    }
    mismatches
}

fn parse_barrier(row: (String, u64, String)) -> Result<JournalBarrier, String> {
    let (binlog_file, event_start_position, status) = row;
    Ok(JournalBarrier {
        binlog_file,
        event_start_position,
        status: parse_status(&status)?,
    })
}

fn parse_status(status: &str) -> Result<DdlReplayStatus, String> {
    match status {
        "translation_pending" => Ok(DdlReplayStatus::TranslationPending),
        "prepared" => Ok(DdlReplayStatus::Prepared),
        "applied" => Ok(DdlReplayStatus::Applied),
        "checkpointed" => Ok(DdlReplayStatus::Checkpointed),
        "blocked" => Ok(DdlReplayStatus::Blocked),
        other => Err(format!("unknown automatic DDL journal status `{other}`")),
    }
}

pub fn build_translation_pending_sql(table: &str, event: &DdlEvent) -> String {
    format!(
        "INSERT INTO {} (source_identity,source_server_id,binlog_file,event_start_position,event_end_position,schema_name,raw_sql,transformation_version,generated_sql,canonical_ast,pre_state,expected_post_state,status) VALUES ({},{},{},{},{},{},{},'translator-unavailable',NULL,'','','','translation_pending')",
        quote_identifier_path(table),
        quote_sql_literal(&event.source_identity),
        event.source_server_id,
        quote_sql_literal(&event.binlog_file),
        event.event_start_position,
        event.event_end_position,
        quote_sql_literal(&event.schema_name),
        quote_sql_literal(&event.raw_sql),
    )
}

pub fn build_promote_translation_sql(
    table: &str,
    event: &DdlEvent,
    evidence: &DdlSemanticEvidence,
) -> String {
    format!(
        "UPDATE {} SET transformation_version={},generated_sql={},canonical_ast={},pre_state={},expected_post_state={},status='prepared' WHERE source_identity={} AND source_server_id={} AND binlog_file={} AND event_start_position={} AND event_end_position={} AND schema_name={} AND raw_sql={} AND status='translation_pending'",
        quote_identifier_path(table),
        quote_sql_literal(&evidence.transformation_version),
        evidence
            .generated_sql
            .as_deref()
            .map(quote_sql_literal)
            .unwrap_or_else(|| "NULL".to_string()),
        quote_sql_literal(&evidence.canonical_ast),
        quote_sql_literal(&evidence.pre_state),
        quote_sql_literal(&evidence.expected_post_state),
        quote_sql_literal(&event.source_identity),
        event.source_server_id,
        quote_sql_literal(&event.binlog_file),
        event.event_start_position,
        event.event_end_position,
        quote_sql_literal(&event.schema_name),
        quote_sql_literal(&event.raw_sql),
    )
}

pub fn build_prepare_sql(table: &str, event: &DdlEvent, evidence: &DdlSemanticEvidence) -> String {
    format!(
        "INSERT INTO {} (source_identity,source_server_id,binlog_file,event_start_position,event_end_position,schema_name,raw_sql,transformation_version,generated_sql,canonical_ast,pre_state,expected_post_state,status) VALUES ({},{},{},{},{},{},{},{},{},{},{},{},'prepared')",
        quote_identifier_path(table),
        quote_sql_literal(&event.source_identity),
        event.source_server_id,
        quote_sql_literal(&event.binlog_file),
        event.event_start_position,
        event.event_end_position,
        quote_sql_literal(&event.schema_name),
        quote_sql_literal(&event.raw_sql),
        quote_sql_literal(&evidence.transformation_version),
        evidence
            .generated_sql
            .as_deref()
            .map(quote_sql_literal)
            .unwrap_or_else(|| "NULL".to_string()),
        quote_sql_literal(&evidence.canonical_ast),
        quote_sql_literal(&evidence.pre_state),
        quote_sql_literal(&evidence.expected_post_state),
    )
}

pub fn build_barrier_select_sql(
    journal_table: &str,
    recovery_table: &str,
    source_identity: &str,
) -> String {
    let journal = quote_identifier_path(journal_table);
    let active = active_barrier_predicate(recovery_table, source_identity);
    format!(
        "SELECT journal.binlog_file,journal.event_start_position,journal.status FROM {journal} journal WHERE {active} ORDER BY journal.binlog_file,journal.event_start_position LIMIT 1"
    )
}

pub(super) fn journal_source_identity_pattern(source_identity: &str) -> String {
    let escaped_identity = source_identity
        .replace('=', "==")
        .replace('%', "=%")
        .replace('_', "=_");
    format!("{escaped_identity}#server-id==%")
}

fn active_barrier_predicate(recovery_table: &str, source_identity: &str) -> String {
    let pattern = journal_source_identity_pattern(source_identity);
    format!(
        "journal.source_identity LIKE {} ESCAPE '=' AND journal.status IN ('translation_pending','prepared','blocked') AND NOT EXISTS (SELECT 1 FROM {} recovery WHERE recovery.status IN ('committed','verified') AND recovery.old_barrier_source_identity = journal.source_identity AND recovery.old_barrier_file = journal.binlog_file AND recovery.old_barrier_start_position = journal.event_start_position AND recovery.old_barrier_end_position = journal.event_end_position AND recovery.old_barrier_raw_sql_sha256 = SHA2(journal.raw_sql, 256))",
        quote_sql_literal(&pattern),
        quote_identifier_path(recovery_table),
    )
}

pub fn build_status_select_sql(table: &str, event: &DdlEvent) -> String {
    format!(
        "SELECT source_server_id,status,raw_sql,event_end_position,schema_name,transformation_version,generated_sql,canonical_ast,pre_state,expected_post_state,source_identity,binlog_file FROM {} WHERE source_identity={} AND binlog_file={} AND event_start_position={} LIMIT 1",
        quote_identifier_path(table),
        quote_sql_literal(&event.source_identity),
        quote_sql_literal(&event.binlog_file),
        event.event_start_position,
    )
}

pub fn build_transition_sql(
    table: &str,
    event: &DdlEvent,
    from: DdlReplayStatus,
    to: DdlReplayStatus,
) -> String {
    format!(
        "UPDATE {} SET status='{}' WHERE source_identity={} AND source_server_id={} AND binlog_file={} AND event_start_position={} AND event_end_position={} AND schema_name={} AND raw_sql={} AND status='{}'",
        quote_identifier_path(table),
        to.as_str(),
        quote_sql_literal(&event.source_identity),
        event.source_server_id,
        quote_sql_literal(&event.binlog_file),
        event.event_start_position,
        event.event_end_position,
        quote_sql_literal(&event.schema_name),
        quote_sql_literal(&event.raw_sql),
        from.as_str(),
    )
}

pub fn build_recover_blocked_sql(
    table: &str,
    event: &DdlEvent,
    evidence: &DdlSemanticEvidence,
) -> String {
    format!(
        "UPDATE {} SET transformation_version={},generated_sql={},canonical_ast={},pre_state={},expected_post_state={},status='applied' WHERE source_identity={} AND source_server_id={} AND binlog_file={} AND event_start_position={} AND event_end_position={} AND schema_name={} AND raw_sql={} AND status='blocked'",
        quote_identifier_path(table),
        quote_sql_literal(&evidence.transformation_version),
        evidence
            .generated_sql
            .as_deref()
            .map_or_else(|| "NULL".to_string(), quote_sql_literal),
        quote_sql_literal(&evidence.canonical_ast),
        quote_sql_literal(&evidence.pre_state),
        quote_sql_literal(&evidence.expected_post_state),
        quote_sql_literal(&event.source_identity),
        event.source_server_id,
        quote_sql_literal(&event.binlog_file),
        event.event_start_position,
        event.event_end_position,
        quote_sql_literal(&event.schema_name),
        quote_sql_literal(&event.raw_sql),
    )
}

pub fn replay_action(
    event: &DdlEvent,
    status: Option<DdlReplayStatus>,
) -> Result<super::DdlReplayAction, String> {
    match status {
        None | Some(DdlReplayStatus::TranslationPending) => {
            Ok(super::DdlReplayAction::PrepareAndExecute)
        }
        Some(DdlReplayStatus::Prepared) => Err(format!(
            "ambiguous automatic DDL at {}:{}; inspect target state before resolving journal entry",
            event.binlog_file, event.event_start_position
        )),
        Some(DdlReplayStatus::Blocked) => Err(format!(
            "blocked automatic DDL at {}:{} requires operator resolution",
            event.binlog_file, event.event_start_position
        )),
        Some(DdlReplayStatus::Applied) => Ok(super::DdlReplayAction::CheckpointOnly),
        Some(DdlReplayStatus::Checkpointed) => Ok(super::DdlReplayAction::AlreadyCheckpointed),
    }
}
