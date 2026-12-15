use super::*;
use crate::live::ddl_semantics::DDL_TRANSFORMATION_VERSION;

const REPLICATED_CTAS_CREATE_SQL: &str = "CREATE TABLE `artists_total_projects_bak_20261127` (\n  `id` mediumint(8) unsigned NOT NULL DEFAULT 0,\n  `total_projects` mediumint(3) unsigned NOT NULL DEFAULT 0\n)";
const REPLICATED_CTAS_QUERY_END: u64 = 241_148_243;
const REPLICATED_CTAS_TABLE_MAP_START: u32 = 241_148_408;
const REPLICATED_CTAS_TABLE_MAP_LENGTH: u32 = 30;
const REPLICATED_CTAS_WRITE_LENGTH: u32 = 100;
const REPLICATED_CTAS_XID_LENGTH: u32 = 19;
const REPLICATED_CTAS_XID_END: u32 = REPLICATED_CTAS_TABLE_MAP_START
    + REPLICATED_CTAS_TABLE_MAP_LENGTH
    + REPLICATED_CTAS_WRITE_LENGTH
    + REPLICATED_CTAS_XID_LENGTH;

fn replicated_ctas_ddl() -> DdlEvent {
    DdlEvent {
        source_identity: "source#server-id=3".into(),
        source_server_id: 3,
        binlog_file: "mysqld-bin.003642".into(),
        event_start_position: 241_148_006,
        event_end_position: REPLICATED_CTAS_QUERY_END,
        schema_name: "globalcomix".into(),
        raw_sql: REPLICATED_CTAS_CREATE_SQL.into(),
    }
}

fn replicated_ctas_header(event_length: u32, next_event_position: u32) -> EventHeader {
    EventHeader {
        timestamp: 1,
        event_type: 0,
        server_id: 3,
        event_length,
        next_event_position,
        event_flags: 0,
    }
}

fn replicated_ctas_group_events() -> Vec<(EventHeader, BinlogEvent)> {
    let table_id = 1650;
    vec![
        (
            replicated_ctas_header(
                REPLICATED_CTAS_TABLE_MAP_LENGTH,
                REPLICATED_CTAS_TABLE_MAP_START + REPLICATED_CTAS_TABLE_MAP_LENGTH,
            ),
            BinlogEvent::TableMapEvent(mysql_cdc::events::table_map_event::TableMapEvent {
                table_id,
                database_name: "globalcomix".into(),
                table_name: "artists_total_projects_bak_20261127".into(),
                column_types: vec![9, 9],
                column_metadata: vec![0, 0],
                null_bitmap: vec![false, false],
                table_metadata: None,
            }),
        ),
        (
            replicated_ctas_header(
                REPLICATED_CTAS_WRITE_LENGTH,
                REPLICATED_CTAS_TABLE_MAP_START
                    + REPLICATED_CTAS_TABLE_MAP_LENGTH
                    + REPLICATED_CTAS_WRITE_LENGTH,
            ),
            BinlogEvent::WriteRowsEvent(MysqlCdcWriteRowsEvent {
                table_id,
                flags: 1,
                columns_number: 2,
                columns_present: vec![true, true],
                rows: vec![RowData::new(vec![
                    Some(MySqlValue::MediumInt(1)),
                    Some(MySqlValue::MediumInt(2)),
                ])],
            }),
        ),
        (
            replicated_ctas_header(REPLICATED_CTAS_XID_LENGTH, REPLICATED_CTAS_XID_END),
            BinlogEvent::XidEvent(XidEvent { xid: 3_962_173_155 }),
        ),
    ]
}

fn replicated_ctas_query_event() -> BinlogEvent {
    BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".into(),
        sql_statement: REPLICATED_CTAS_CREATE_SQL.into(),
    })
}

#[test]
fn admitted_source_only_release_move_procedures_bypass_qualification_rejection() {
    for source_sql in [
        include_str!("../../../../fixtures/ddl/create-apply-release-move-purchase-repair.sql"),
        include_str!("../../../../fixtures/ddl/create-apply-release-move-purchase-repair-95.sql"),
    ] {
        let event = BinlogEvent::QueryEvent(QueryEvent {
            thread_id: 1,
            duration: 0,
            error_code: 0,
            status_variables: Vec::new(),
            database_name: "fixture_cdc".to_string(),
            sql_statement: source_sql.trim_end().to_string(),
        });
        let state = StructuredEventState::new(Some("fixture_cdc".to_string()));

        assert!(
            automatically_handled_ddl_event(
                "production-source",
                "mysqld-bin.000777",
                &event_header(2, 777),
                &event,
                &state,
            )
            .is_some(),
            "source-only procedure variant must enter automatic replay"
        );
    }
}

#[test]
fn commented_add_key_is_automatically_admitted_with_raw_source_identity() {
    let sql = "/* ApplicationName=DBeaver 26.2.0 - SQLEditor <Script.sql> */ ALTER TABLE comics_contributors ADD KEY idx_name (name)";
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: [&[1][..], &0_u64.to_le_bytes()].concat(),
        database_name: "fixture_cdc".into(),
        sql_statement: sql.into(),
    });
    let state = StructuredEventState::new(Some("fixture_cdc".into()));
    let (_, ddl) = automatically_handled_ddl_event(
        "source",
        "bin.000001",
        &event_header(2, 180),
        &event,
        &state,
    )
    .expect("observed commented index addition enters normal replay");
    assert_eq!(ddl.raw_sql, sql);
    assert_eq!(ddl.binlog_file, "bin.000001");
    assert_eq!(ddl.event_end_position, 180);
}

#[test]
fn shared_leading_comments_admit_supported_ddl_without_changing_raw_identity() {
    let state = StructuredEventState::new(Some("fixture_cdc".into()));
    for statement in [
        "CREATE INDEX idx_new ON accounts (handle)",
        "DROP INDEX idx_new ON accounts",
        "DROP PROCEDURE IF EXISTS apply_release_move_purchase_repair",
        "DROP TRIGGER IF EXISTS prevent_deactivating_cloned_archives",
        "ALTER TABLE accounts RENAME COLUMN IF EXISTS old_name TO new_name",
    ] {
        let sql = format!("/* client's 'context' dotted.name */ -- line\n# context\n{statement}");
        let event = BinlogEvent::QueryEvent(QueryEvent {
            thread_id: 1,
            duration: 0,
            error_code: 0,
            status_variables: [&[1][..], &0_u64.to_le_bytes()].concat(),
            database_name: "fixture_cdc".into(),
            sql_statement: sql.clone(),
        });
        let (_, ddl) = automatically_handled_ddl_event(
            "source",
            "bin.000001",
            &event_header(2, 180),
            &event,
            &state,
        )
        .unwrap_or_else(|| panic!("supported statement rejected: {statement}"));
        assert_eq!(ddl.raw_sql, sql);
        assert_eq!(ddl.event_end_position, 180);
    }
}

#[test]
fn escaped_ddl_requires_captured_mode_for_automatic_admission_and_keeps_raw_sql() {
    let sql = r"ALTER TABLE t ADD COLUMN c VARCHAR(40) DEFAULT 'a\n'";
    let event_with_mode = |status_variables| {
        BinlogEvent::QueryEvent(QueryEvent {
            thread_id: 1,
            duration: 0,
            error_code: 0,
            status_variables,
            database_name: "fixture_cdc".into(),
            sql_statement: sql.into(),
        })
    };
    let state = StructuredEventState::new(Some("fixture_cdc".into()));
    let header = event_header(2, 180);
    let event = event_with_mode(Vec::new());
    assert!(
        automatically_handled_ddl_event("source", "bin.000001", &header, &event, &state).is_none()
    );
    let event = event_with_mode([&[1][..], &0_u64.to_le_bytes()].concat());
    let (_, ddl) = automatically_handled_ddl_event("source", "bin.000001", &header, &event, &state)
        .expect("captured mode admits decoded DDL");
    assert_eq!(ddl.raw_sql, sql);
}

#[test]
fn no_backslash_ddl_admission_ignores_dotted_literal_but_not_qualified_table() {
    let state = StructuredEventState::new(Some("fixture_cdc".into()));
    let header = event_header(2, 180);
    for (sql, admitted) in [
        (
            r"ALTER TABLE t ADD COLUMN c VARCHAR(40) DEFAULT 'a\''other.table'",
            true,
        ),
        (
            r"ALTER TABLE other.table ADD COLUMN c VARCHAR(40) DEFAULT 'a\''other.table'",
            false,
        ),
        (
            r"ALTER TABLE t ADD COLUMN c VARCHAR(40) DEFAULT 'trail\' /*! , ADD COLUMN hidden INT */",
            false,
        ),
    ] {
        let event = BinlogEvent::QueryEvent(QueryEvent {
            thread_id: 1,
            duration: 0,
            error_code: 0,
            status_variables: [&[1][..], &(1_u64 << 20).to_le_bytes()].concat(),
            database_name: "fixture_cdc".into(),
            sql_statement: sql.into(),
        });
        assert_eq!(
            automatically_handled_ddl_event("source", "bin.000001", &header, &event, &state)
                .is_some(),
            admitted,
            "{sql}"
        );
    }
}

#[test]
fn source_query_ddl_is_replayed_as_checkpointed_statement() {
    let mut applier = crate::row::RowApplier::new(RecordingExecutor::default());
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE TABLE now_applied (id int)".to_string(),
    });

    let outcome = handle_structured_event(
        &mut applier,
        &resolver,
        &mut state,
        "mysqld-bin.000777",
        &event_header(99, 180),
        &event,
    )
    .expect("source DDL should replay");

    assert_eq!(outcome.policy, EventPolicy::CommitTransaction);
    assert_eq!(
        outcome.resume_coordinate,
        Some(BinlogCoordinate {
            file: "mysqld-bin.000777".to_string(),
            position: 180,
        })
    );
    assert_eq!(
        applier
            .executor()
            .statements
            .borrow()
            .iter()
            .map(|statement| statement.sql.clone())
            .collect::<Vec<_>>(),
        vec!["CREATE TABLE now_applied (id int)".to_string()]
    );
}

#[test]
fn supported_ddl_replays_without_translation_barrier() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE INDEX idx_home_feed_panel_candidates_filter ON home_feed_panel_candidates (filter_prompt_version)".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    let outcome = handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal: &journal,
            semantic_inventory: &RecordingSemanticInventory::default(),
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
    .expect("compatible DDL replay")
    .expect("automatic DDL outcome");

    assert_eq!(
        outcome.resume_coordinate,
        Some(BinlogCoordinate {
            file: "mysqld-bin.000777".to_string(),
            position: 180,
        })
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PREPARE",
            "EXEC",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn production_add_column_ddl_is_admitted_by_live_stream() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "ALTER TABLE `home_feed_panel_candidates` ADD COLUMN `filter_prompt_version` VARCHAR(64) DEFAULT NULL COMMENT 'sanitized description' AFTER `filter_reason`".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &RecordingSemanticInventory::default(),
        "production-source",
        &mut context,
        &event_header(2, 180),
        &event,
    )
    .expect("production ADD COLUMN must enter automatic replay")
    .expect("DDL outcome");

    assert_eq!(
        outcome.resume_coordinate.map(|value| value.position),
        Some(180)
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PREPARE",
            "EXEC",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn production_float_unsigned_add_column_is_admitted_by_live_stream() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("globalcomix".to_string()));
    let mut current_file = "mysqld-bin.002769".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: "ALTER TABLE `comics_top_stats`\n    ADD COLUMN `value_1_day` FLOAT UNSIGNED NOT NULL DEFAULT 0 AFTER `statistic`"
            .to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &RecordingSemanticInventory::default(),
        "globalcomix-prod-mariadb-2026-01",
        &mut context,
        &event_header(3, 329601175),
        &event,
    )
    .expect("FLOAT UNSIGNED ADD COLUMN must enter automatic replay")
    .expect("DDL outcome");

    assert_eq!(
        outcome.resume_coordinate.map(|value| value.position),
        Some(329601175)
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PREPARE",
            "EXEC",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn existing_translation_pending_tinyint_add_column_is_proven_and_checkpointed() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let semantic_inventory = RecordingSemanticInventory {
        evidence: super::super::super::ddl_semantics::DdlSemanticEvidence {
            transformation_version: "test-v1".to_string(),
            generated_sql: None,
            canonical_ast: "{\"family\":\"table\"}".to_string(),
            pre_state: "already-applied".to_string(),
            expected_post_state: "already-applied".to_string(),
        },
        observed_state: "already-applied".to_string(),
        use_live_transform: true,
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("globalcomix".to_string()));
    let mut current_file = "mysqld-bin.002858".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: "ALTER TABLE `artists_settings`\n    ADD COLUMN `disable_sam` TINYINT(1) UNSIGNED NOT NULL DEFAULT 0 AFTER `markup_before_transaction_fee`"
            .to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some(
            "stream-binlog:globalcomix-prod-mariadb-resync-2026-08-13",
        ),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let header = EventHeader {
        timestamp: 0,
        event_type: 2,
        server_id: 3,
        event_length: 223,
        next_event_position: 961208336,
        event_flags: 0,
    };

    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "globalcomix-prod-mariadb-resync-2026-08-13",
        &mut context,
        &header,
        &event,
    )
    .expect("existing TINYINT ADD COLUMN must recover automatically")
    .expect("DDL outcome");

    assert_eq!(
        outcome.resume_coordinate,
        Some(BinlogCoordinate {
            file: "mysqld-bin.002858".to_string(),
            position: 961208336,
        })
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PROMOTE",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn existing_translation_pending_releases_downloads_sort_rebuild_promotes_and_checkpoints() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let semantic_inventory = RecordingSemanticInventory {
        evidence: super::super::super::ddl_semantics::DdlSemanticEvidence {
            transformation_version: "test-v1".to_string(),
            generated_sql: None,
            canonical_ast: "{\"family\":\"table\"}".to_string(),
            pre_state: "already-applied".to_string(),
            expected_post_state: "already-applied".to_string(),
        },
        observed_state: "already-applied".to_string(),
        use_live_transform: true,
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("globalcomix".to_string()));
    let mut current_file = "mysqld-bin.002938".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: include_str!("../../../../fixtures/ddl/alter-releases-downloads-sort.sql")
            .to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some(
            "stream-binlog:globalcomix-prod-mariadb-resync-2026-08-13",
        ),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let header = EventHeader {
        timestamp: 0,
        event_type: 2,
        server_id: 3,
        event_length: 334,
        next_event_position: 41241330,
        event_flags: 0,
    };

    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "globalcomix-prod-mariadb-resync-2026-08-13",
        &mut context,
        &header,
        &event,
    )
    .expect("existing releases index barrier must recover automatically")
    .expect("DDL outcome");

    assert_eq!(
        outcome.resume_coordinate,
        Some(BinlogCoordinate {
            file: "mysqld-bin.002938".to_string(),
            position: 41241330,
        })
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PROMOTE",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

const CONTENT_SECTIONS_EVENTS_RAW_SEEN_DDL: &str = "ALTER TABLE `content_sections_events_raw`\n\
    ADD COLUMN IF NOT EXISTS `direct_seen_at` timestamp NULL DEFAULT NULL\n\
        COMMENT 'When CmsEventsBufferManager (direct write) first saw this event',\n\
    ADD COLUMN IF NOT EXISTS `sync_seen_at` timestamp NULL DEFAULT NULL\n\
        COMMENT 'When ContentSectionsEventSyncService (Mixpanel Export) first saw it',\n\
    ALGORITHM=INSTANT";

const CONTENT_SECTIONS_EVENTS_RAW_SEEN_TARGET_SQL: &str = "ALTER TABLE `content_sections_events_raw` ADD COLUMN `direct_seen_at` TIMESTAMP NULL DEFAULT NULL COMMENT 'When CmsEventsBufferManager (direct write) first saw this event', ADD COLUMN `sync_seen_at` TIMESTAMP NULL DEFAULT NULL COMMENT 'When ContentSectionsEventSyncService (Mixpanel Export) first saw it', ALGORITHM=INSTANT";

#[test]
fn existing_translation_pending_content_sections_seen_columns_replays_and_checkpoints() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let mut semantic_inventory = RecordingSemanticInventory::default();
    semantic_inventory.evidence.transformation_version = DDL_TRANSFORMATION_VERSION.into();
    semantic_inventory.evidence.generated_sql =
        Some(CONTENT_SECTIONS_EVENTS_RAW_SEEN_TARGET_SQL.into());
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("globalcomix".to_string()));
    let mut current_file = "mysqld-bin.002893".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: CONTENT_SECTIONS_EVENTS_RAW_SEEN_DDL.to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some(
            "stream-binlog:globalcomix-prod-mariadb-resync-2026-08-13",
        ),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let header = EventHeader {
        timestamp: 0,
        event_type: 2,
        server_id: 3,
        event_length: 466,
        next_event_position: 7_899_792,
        event_flags: 0,
    };

    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "globalcomix-prod-mariadb-resync-2026-08-13",
        &mut context,
        &header,
        &event,
    )
    .expect("existing multi-column ADD COLUMN barrier must recover automatically")
    .expect("DDL outcome");

    assert_eq!(
        outcome.resume_coordinate,
        Some(BinlogCoordinate {
            file: "mysqld-bin.002893".to_string(),
            position: 7_899_792,
        })
    );
    assert_eq!(
        journal
            .evidence
            .borrow()
            .as_ref()
            .and_then(|evidence| evidence.generated_sql.as_deref()),
        Some(CONTENT_SECTIONS_EVENTS_RAW_SEEN_TARGET_SQL)
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PROMOTE",
            "EXEC",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn existing_translation_pending_comics_assets_files_nsfw_score_replays_and_checkpoints() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let semantic_inventory = RecordingSemanticInventory {
        use_live_transform: true,
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("globalcomix".to_string()));
    let mut current_file = "mysqld-bin.003816".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: include_str!(
            "../../../../fixtures/ddl/alter-comics-assets-files-nsfw-score.sql"
        )
        .trim_end()
        .to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some(
            "stream-binlog:globalcomix-prod-mariadb-resync-2026-08-13",
        ),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let header = EventHeader {
        timestamp: 0,
        event_type: 2,
        server_id: 3,
        event_length: 351,
        next_event_position: 581_119_829,
        event_flags: 0,
    };

    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "globalcomix-prod-mariadb-resync-2026-08-13",
        &mut context,
        &header,
        &event,
    )
    .expect("existing DECIMAL UNSIGNED INSTANT barrier must recover automatically")
    .expect("DDL outcome");

    assert_eq!(
        outcome.resume_coordinate,
        Some(BinlogCoordinate {
            file: "mysqld-bin.003816".to_string(),
            position: 581_119_829,
        })
    );
    assert_eq!(
        journal
            .evidence
            .borrow()
            .as_ref()
            .and_then(|evidence| evidence.generated_sql.as_deref()),
        Some(concat!(
            "ALTER TABLE `comics_assets_files` ADD COLUMN `nsfw_score` DECIMAL(5,4) UNSIGNED NULL DEFAULT NULL ",
            "COMMENT 'Page NSFW scanner explicit probability 0-1; NULL not scanned or scanned before scores were stored' ",
            "AFTER `nsfw_verdict`, ALGORITHM=INSTANT",
        ))
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PROMOTE",
            "EXEC",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn existing_content_sections_seen_columns_are_checkpointed_without_target_ddl() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let semantic_inventory = RecordingSemanticInventory {
        evidence: super::super::super::ddl_semantics::DdlSemanticEvidence {
            transformation_version: DDL_TRANSFORMATION_VERSION.into(),
            generated_sql: None,
            canonical_ast: "{\"family\":\"table\"}".to_string(),
            pre_state: "already-applied".to_string(),
            expected_post_state: "already-applied".to_string(),
        },
        observed_state: "already-applied".to_string(),
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("globalcomix".to_string()));
    let mut current_file = "mysqld-bin.002893".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: CONTENT_SECTIONS_EVENTS_RAW_SEEN_DDL.to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some(
            "stream-binlog:globalcomix-prod-mariadb-resync-2026-08-13",
        ),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "globalcomix-prod-mariadb-resync-2026-08-13",
        &mut context,
        &event_header(2, 7_899_792),
        &event,
    )
    .expect("converged multi-column ADD COLUMN barrier must recover")
    .expect("DDL outcome");

    assert_eq!(
        journal
            .evidence
            .borrow()
            .as_ref()
            .and_then(|evidence| evidence.generated_sql.as_deref()),
        None
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PROMOTE",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn content_sections_seen_columns_noninstant_alter_remains_translation_pending() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    let semantic_inventory = RecordingSemanticInventory {
        use_live_transform: true,
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("globalcomix".to_string()));
    let mut current_file = "mysqld-bin.002893".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: CONTENT_SECTIONS_EVENTS_RAW_SEEN_DDL
            .replace("ALGORITHM=INSTANT", "ALGORITHM=INPLACE"),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let error = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "globalcomix-prod-mariadb-resync-2026-08-13",
        &mut context,
        &event_header(2, 7_899_792),
        &event,
    )
    .expect_err("unrelated ALGORITHM variants must remain blocked");

    assert!(error.to_string().contains("translator unavailable"));
    assert_eq!(
        *journal.status.borrow(),
        Some(DdlReplayStatus::TranslationPending)
    );
    assert_eq!(operations.borrow().as_slice(), &["TRANSLATION_PENDING"]);
}

#[test]
fn exact_drop_trigger_replays_and_checkpoints_after_normal_journal_proof() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("globalcomix".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: "DROP TRIGGER IF EXISTS prevent_deactivating_cloned_archives".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &RecordingSemanticInventory::default(),
        "source-1",
        &mut context,
        &event_header(4, 200),
        &event,
    )
    .expect("exact DROP TRIGGER must not create a durable translation barrier")
    .expect("automatic DROP TRIGGER outcome");

    assert_eq!(
        outcome.resume_coordinate.map(|value| value.position),
        Some(200)
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PREPARE",
            "EXEC",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn mariadb_rename_column_if_exists_executes_generated_mysql8_sql() {
    let executor = TransactionRecordingExecutor::failing();
    let mut applier = crate::row::RowApplier::new(executor);
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "ALTER TABLE home_feed_captions RENAME COLUMN IF EXISTS arc_start_order TO deprecated_arc_start_order".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let journal = RecordingDdlReplayJournal::default();

    let error = handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal: &journal,
            semantic_inventory: &RecordingSemanticInventory::default(),
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
    .expect_err("forced target failure must expose generated SQL");

    let message = error.to_string();
    assert!(message.contains("ALTER TABLE `home_feed_captions` RENAME COLUMN `arc_start_order` TO `deprecated_arc_start_order`"), "{message}");
    assert!(
        !message.contains("IF EXISTS"),
        "source MariaDB SQL reached target: {message}"
    );
    assert_eq!(*journal.status.borrow(), Some(DdlReplayStatus::Prepared));
}

#[test]
fn unsupported_create_table_stays_translation_pending_without_target_or_checkpoint_execution() {
    let sql = "CREATE TABLE accounts (\
            id BIGINT NOT NULL PRIMARY KEY, \
            email VARCHAR(255) NOT NULL, \
            payload SET('a','b') NOT NULL, \
            created_at DATETIME NOT NULL, \
            KEY idx_accounts_payload (payload)\
        ) ENGINE=InnoDB"
        .to_string();
    assert_translation_pending_without_execution(&sql);
}

#[test]
fn absent_plain_drop_without_source_only_history_stays_pending() {
    let journal = RecordingDdlReplayJournal::default();
    let raw_sql = "DROP TABLE `backup` /* generated by server */";
    let mut inventory = RecordingSemanticInventory::default();
    inventory.evidence.expected_post_state = inventory.evidence.pre_state.clone();
    let ddl = DdlEvent {
        source_identity: "fixture".into(),
        source_server_id: 1,
        binlog_file: "mysqld-bin.000777".into(),
        event_start_position: 161,
        event_end_position: 180,
        schema_name: "fixture_cdc".into(),
        raw_sql: raw_sql.into(),
    };
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: ddl.schema_name.clone(),
        sql_statement: raw_sql.into(),
    });
    let error = capture_automatic_ddl_evidence(&inventory, &journal, &ddl, &event).unwrap_err();
    assert!(matches!(error, ApplyBinlogError::DdlBlocked(_)));
    assert_eq!(
        *journal.status.borrow(),
        Some(DdlReplayStatus::TranslationPending)
    );
    assert!(journal.evidence.borrow().is_none());
}

#[test]
fn standalone_keyless_no_options_create_stays_translation_pending_without_execution() {
    assert_translation_pending_without_execution_with_error(
        "CREATE TABLE `artists_total_projects_bak_20261127` (\n  `id` mediumint(8) unsigned NOT NULL DEFAULT 0,\n  `total_projects` mediumint(3) unsigned NOT NULL DEFAULT 0\n)",
        None,
    );
}

#[test]
fn escaped_default_stays_pending_without_target_or_checkpoint_execution() {
    assert_translation_pending_without_execution(
        r"ALTER TABLE accounts ALTER COLUMN handle SET DEFAULT 'line\nbreak'",
    );
}

#[test]
fn drop_and_readd_with_unsupported_type_stays_translation_pending() {
    assert_translation_pending_without_execution(
        "ALTER TABLE home_feed_hot_takes DROP COLUMN IF EXISTS text_flag, ADD COLUMN IF NOT EXISTS text_flag GEOMETRY NULL",
    );
}

fn assert_translation_pending_without_execution(sql: &str) {
    assert_translation_pending_without_execution_with_error(sql, Some("translator unavailable"));
}

fn assert_translation_pending_without_execution_with_error(
    sql: &str,
    expected_error: Option<&str>,
) {
    let executor = TransactionRecordingExecutor::default();
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::default();
    let semantic_inventory = RecordingSemanticInventory {
        use_live_transform: true,
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: sql.to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let error = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "production-source",
        &mut context,
        &event_header(2, 180),
        &event,
    )
    .expect_err("unsupported DDL must remain translation-pending");

    if let Some(expected) = expected_error {
        assert!(error.to_string().contains(expected));
    } else {
        assert!(!error.to_string().is_empty());
    }
    assert_eq!(
        *journal.status.borrow(),
        Some(DdlReplayStatus::TranslationPending)
    );
    assert_eq!(
        journal.operations.borrow().as_slice(),
        &["TRANSLATION_PENDING"]
    );
    assert!(applier.executor().operations().is_empty());
}

struct DurableBlockedCheckpointStore {
    checkpoint: crate::checkpoint::Checkpoint,
    saved: RefCell<Option<crate::checkpoint::Checkpoint>>,
}

impl StreamCheckpointStore for DurableBlockedCheckpointStore {
    fn load_checkpoint(&self) -> Result<Option<crate::checkpoint::Checkpoint>, ApplyBinlogError> {
        Ok(Some(self.checkpoint.clone()))
    }

    fn save_checkpoint(
        &self,
        checkpoint: &crate::checkpoint::Checkpoint,
    ) -> Result<(), ApplyBinlogError> {
        self.saved.replace(Some(checkpoint.clone()));
        Ok(())
    }
}

#[test]
fn unsupported_ddl_keeps_replicator_alive_at_unchanged_checkpoint() {
    let checkpoint_store = DurableBlockedCheckpointStore {
        checkpoint: crate::checkpoint::Checkpoint {
            source_file: "mysqld-bin.000777".to_string(),
            source_position: 100,
            gtid: None,
            event_timestamp: 0,
            last_event: crate::checkpoint::LastEvent {
                event_type: "QueryEvent".to_string(),
                description: "before unsupported DDL".to_string(),
            },
        },
        saved: RefCell::new(None),
    };
    let config = ApplyBinlogConfig {
        source: SourceBinlogConfig {
            binlog_file: "mysqld-bin.000777".to_string(),
            start_position: 100,
            ..SourceBinlogConfig::default()
        },
        max_reconnects: 0,
        reconnect_forever: false,
        ..ApplyBinlogConfig::default()
    };
    let journal = RecordingDdlReplayJournal::default();
    let semantic_inventory = RecordingSemanticInventory {
        use_live_transform: true,
        ..RecordingSemanticInventory::default()
    };
    let starts = RefCell::new(Vec::new());
    let attempts = std::cell::Cell::new(0);

    crate::live::reconnect::run_stream_reconnect_loop(
        &config,
        Some(&checkpoint_store),
        |attempt_config| {
            starts
                .borrow_mut()
                .push(attempt_config.source.start_position);
            attempts.set(attempts.get() + 1);
            if attempts.get() > 1 {
                return Ok(());
            }

            let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::default());
            let resolver = FixtureSchemaResolver;
            let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
            let mut current_file = attempt_config.source.binlog_file.clone();
            let mut transaction = TargetTransaction::default();
            let event = BinlogEvent::QueryEvent(QueryEvent {
                thread_id: 1,
                duration: 0,
                error_code: 0,
                status_variables: Vec::new(),
                database_name: "fixture_cdc".to_string(),
                sql_statement: "CREATE TABLE accounts (\
                    id BIGINT NOT NULL PRIMARY KEY, \
                    email VARCHAR(255) NOT NULL, \
                    payload INT UNSIGNED AS (RAND()) PERSISTENT, \
                    created_at DATETIME NOT NULL, \
                    KEY idx_accounts_payload (payload)\
                ) ENGINE=InnoDB"
                    .to_string(),
            });
            let mut context = StreamEventContext {
                schema_resolver: &resolver,
                state: &mut state,
                target_transaction: &mut transaction,
                checkpoint_store: Some(&checkpoint_store),
                transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
                transaction_checkpoint_name: Some("stream-binlog:test-source"),
                current_file: &mut current_file,
                group_config: TargetTransactionGroupConfig::default(),
            };

            let error = handle_ddl_event(
                &mut applier,
                &journal,
                &semantic_inventory,
                "production-source",
                &mut context,
                &event_header(2, 180),
                &event,
            )
            .expect_err("unsupported CREATE TABLE must block durably");
            assert!(matches!(
                &error,
                ApplyBinlogError::DdlBlocked(reason)
                    if reason.contains("expected IF in generated column, found Some(\"RAND\")")
            ));

            assert!(applier.executor().operations().is_empty());
            Err(error)
        },
        |_| {},
    )
    .expect("durably blocked DDL must keep the replicator process alive");

    assert_eq!(starts.into_inner(), vec![100, 100]);
    assert_eq!(attempts.get(), 2);
    assert_eq!(
        *journal.status.borrow(),
        Some(DdlReplayStatus::TranslationPending)
    );
    assert!(checkpoint_store.saved.borrow().is_none());
}

#[test]
fn production_create_table_replays_existing_translation_pending_barrier() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let semantic_inventory = RecordingSemanticInventory {
        use_live_transform: true,
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("globalcomix".to_string()));
    let mut current_file = "mysqld-bin.002768".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: "CREATE TABLE IF NOT EXISTS `assistant_reply_reports` (\n    `id` int(11) UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,\n    `contact_form_id` int(11) UNSIGNED NOT NULL,\n    `reason` varchar(32) NOT NULL COMMENT 'inaccurate | offensive | sexual_content | other',\n    `reported_reply_index` smallint(5) UNSIGNED NOT NULL\n        COMMENT 'Zero-based index into conversation.messages of the reported assistant turn',\n    `conversation` mediumtext NOT NULL\n        COMMENT 'Slim message JSON as sent to /v1/assistant: ordered role + blocks, card blocks collapsed to entity ids',\n    `is_active` tinyint(1) UNSIGNED NOT NULL DEFAULT 1,\n    `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,\n    `creator_id` int(11) UNSIGNED NOT NULL,\n    UNIQUE KEY `uk_contact_form` (`contact_form_id`),\n    KEY `idx_reason_create_time` (`reason`, `create_time`),\n    CONSTRAINT `fk_assistant_reply_reports_contact_form_id`\n        FOREIGN KEY (`contact_form_id`) REFERENCES `contact_forms` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            .to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "globalcomix-prod-mariadb-2026-01",
        &mut context,
        &event_header(3, 1019084595),
        &event,
    )
    .expect("production CREATE TABLE replay")
    .expect("production CREATE TABLE outcome");

    assert_eq!(outcome.policy, EventPolicy::CommitTransaction);
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PROMOTE",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn altered_assistant_reply_reports_create_remains_translation_pending() {
    let state = StructuredEventState::new(Some("globalcomix".to_string()));
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "globalcomix".to_string(),
        sql_statement: "CREATE TABLE IF NOT EXISTS `assistant_reply_reports` (`id` int(11) UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci".to_string(),
    });

    assert!(
        automatically_handled_ddl_event(
            "globalcomix-prod-mariadb-2026-01",
            "mysqld-bin.002768",
            &event_header(3, 1019084595),
            &event,
            &state,
        )
        .is_none()
    );
    assert!(
        manual_ddl_event(
            "globalcomix-prod-mariadb-2026-01",
            "mysqld-bin.002768",
            &event_header(3, 1019084595),
            &event,
            &state,
        )
        .is_some()
    );
}

#[test]
fn ctas_unsupported_partition_clause_stays_translation_pending() {
    assert_translation_pending_without_execution(
        "CREATE TABLE accounts (id BIGINT NOT NULL) ENGINE=InnoDB PARTITION BY HASH (id) PARTITIONS 2",
    );
}

#[test]
fn fixture_create_table_executes_evidence_sql_and_checkpoints_once() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE TABLE accounts (\
            id BIGINT NOT NULL PRIMARY KEY, \
            email VARCHAR(255) NOT NULL, \
            payload VARCHAR(64) NOT NULL, \
            KEY idx_accounts_payload (payload)\
        ) ENGINE=InnoDB"
            .to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "production-source",
        &mut context,
        &event_header(2, 180),
        &event,
    )
    .expect("fixture CREATE TABLE replay")
    .expect("fixture CREATE TABLE outcome");

    assert_eq!(outcome.policy, EventPolicy::CommitTransaction);
    assert_eq!(
        journal
            .evidence
            .borrow()
            .as_ref()
            .and_then(|evidence| evidence.generated_sql.as_deref()),
        Some(
            "CREATE TABLE `accounts` (`id` BIGINT NOT NULL, `email` VARCHAR(255) NOT NULL, `payload` VARCHAR(64) NOT NULL, PRIMARY KEY (`id`), KEY `idx_accounts_payload` (`payload`)) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
        )
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "PREPARE",
            "EXEC",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT"
        ]
    );
}

#[test]
fn row_binlog_ctas_create_rejects_present_target_without_execution_or_checkpoint() {
    let executor = TransactionRecordingExecutor::default();
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::default();
    let semantic_inventory = RecordingSemanticInventory {
        present_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE TABLE accounts (\
            id BIGINT NOT NULL PRIMARY KEY, \
            email VARCHAR(255) NOT NULL, \
            payload VARCHAR(64) NOT NULL, \
            KEY idx_accounts_payload (payload)\
        ) ENGINE=InnoDB"
            .to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let header = event_header(2, 180);
    let BinlogEvent::QueryEvent(query) = &event else {
        unreachable!("fixture CREATE TABLE query event");
    };
    let ddl_event = ddl_event("production-source", "mysqld-bin.000777", &header, query);
    let error = prepare_and_execute_automatic_ddl(
        &mut applier,
        &journal,
        &semantic_inventory,
        AutomaticDdlInput {
            context: &mut context,
            header: &header,
            event: &event,
        },
        &ddl_event,
    )
    .expect_err("present target must reject CREATE TABLE evidence");

    assert!(error.to_string().contains("already exists"), "{error}");
    assert_eq!(
        *journal.status.borrow(),
        Some(DdlReplayStatus::TranslationPending)
    );
    assert_eq!(
        journal.operations.borrow().as_slice(),
        &["TRANSLATION_PENDING"]
    );
    assert!(applier.executor().operations().is_empty());
}

#[test]
fn unsupported_ddl_persists_barrier_then_replays_after_translator_upgrade() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    let semantic_inventory = RecordingSemanticInventory::default();
    semantic_inventory.translator_available.set(false);
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "ALTER TABLE home_feed_captions RENAME COLUMN IF EXISTS arc_start_order TO deprecated_arc_start_order".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let first_error = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "production-source",
        &mut context,
        &event_header(2, 180),
        &event,
    )
    .expect_err("missing translator must block the checkpoint");

    assert!(
        first_error
            .to_string()
            .contains("translator implementation unavailable")
    );
    assert_eq!(
        *journal.status.borrow(),
        Some(DdlReplayStatus::TranslationPending)
    );
    assert_eq!(operations.borrow().as_slice(), &["TRANSLATION_PENDING"]);

    semantic_inventory.translator_available.set(true);
    let outcome = handle_ddl_event(
        &mut applier,
        &journal,
        &semantic_inventory,
        "production-source",
        &mut context,
        &event_header(2, 180),
        &event,
    )
    .expect("translator upgrade must replay automatically")
    .expect("DDL event outcome");

    assert_eq!(
        outcome
            .resume_coordinate
            .as_ref()
            .map(|value| value.position),
        Some(180)
    );
    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "TRANSLATION_PENDING",
            "PROMOTE",
            "EXEC",
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
    assert_eq!(*journal.status.borrow(), Some(DdlReplayStatus::Applied));
}

#[test]
fn unsupported_index_ddl_is_manual_before_journal_prepare_or_execution() {
    for sql in [
        "CREATE UNIQUE INDEX idx_handle ON accounts (handle)",
        "CREATE INDEX idx_handle ON accounts (handle) USING HASH",
        "DROP INDEX IF EXISTS idx_handle ON accounts",
        "CREATE INDEX idx_handle ON other_db.accounts (handle)",
        "CREATE INDEX idx_handle ON other_db . accounts (handle)",
        "CREATE INDEX idx_handle ON other_db /* comment */ . accounts (handle)",
        "CREATE INDEX idx_handle ON other_db. /* comment */ accounts (handle)",
        "CREATE INDEX `idx_handle` ON `other_db`/**/.`accounts` (`handle`)",
        "CREATE INDEX \"idx_handle\" ON \"accounts\" (\"handle\")",
        "CREATE INDEX other_db.idx_handle ON accounts (handle)",
        "CREATE INDEX idx_handle ON accounts (handle), idx_other ON accounts (id)",
        "CREATE INDEX idx_handle ON accounts ((lower(email)))",
        "CREATE INDEX idx_handle ON accounts (handle",
    ] {
        let event = BinlogEvent::QueryEvent(QueryEvent {
            thread_id: 1,
            duration: 0,
            error_code: 0,
            status_variables: Vec::new(),
            database_name: "fixture_cdc".to_string(),
            sql_statement: sql.to_string(),
        });
        let state = StructuredEventState::new(Some("fixture_cdc".to_string()));
        assert!(
            automatically_handled_ddl_event(
                "production-source",
                "mysqld-bin.000777",
                &event_header(2, 180),
                &event,
                &state,
            )
            .is_none(),
            "unsupported DDL entered automatic admission: {sql}"
        );
        assert!(
            manual_ddl_event(
                "production-source",
                "mysqld-bin.000777",
                &event_header(2, 180),
                &event,
                &state,
            )
            .is_some(),
            "unsupported DDL did not route to manual ledger: {sql}"
        );
    }
}

#[test]
fn applied_only_restart_finalizes_journal_and_checkpoint_atomically_without_replay() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "DROP INDEX idx_old_accounts ON accounts".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Applied);

    handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal: &journal,
            semantic_inventory: &RecordingSemanticInventory::default(),
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
    .expect("applied-only restart should finalize")
    .expect("automatic DDL outcome");

    assert_eq!(
        operations.borrow().as_slice(),
        &["BEGIN", "LOCK_CHECKPOINT", "EXEC", "CHECKPOINT", "COMMIT",]
    );
}

#[test]
fn prepared_restart_with_proven_post_state_finalizes_without_replay() {
    assert_prepared_ddl_finalizes_without_target_ddl(
        "CREATE INDEX idx_accounts_handle ON accounts (handle)",
        RecordingSemanticInventory::default().evidence,
    );
}

#[test]
fn prepared_source_only_drop_finalizes_without_target_ddl() {
    let absent = r#"{"tables":[{"name":"backup","definition":null,"runtime":null}],"indexes":[],"foreign_keys":[],"triggers":[]}"#;
    assert_prepared_ddl_finalizes_without_target_ddl(
        "DROP TABLE `backup` /* generated by server */",
        DdlSemanticEvidence {
            transformation_version: "source-only-ctas-drop-v1".into(),
            generated_sql: None,
            canonical_ast: r#"{"source_sql_mode":null,"source_only_create":{"source_identity":"production-source#server-id=2","binlog_file":"mysqld-bin.000776","event_start_position":500}}"#.into(),
            pre_state: absent.into(),
            expected_post_state: absent.into(),
        },
    );
}

fn assert_prepared_ddl_finalizes_without_target_ddl(sql: &str, evidence: DdlSemanticEvidence) {
    let semantic_inventory = RecordingSemanticInventory {
        observed_state: evidence.expected_post_state.clone(),
        ..RecordingSemanticInventory::default()
    };
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: sql.into(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Prepared);
    *journal.evidence.borrow_mut() = Some(evidence);

    handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal: &journal,
            semantic_inventory: &semantic_inventory,
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
    .expect("prepared semantic recovery")
    .expect("automatic DDL outcome");

    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "APPLIED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn blocked_create_with_matching_current_post_state_recovers_without_replay() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE TABLE accounts (id BIGINT NOT NULL PRIMARY KEY) ENGINE=InnoDB"
            .to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Blocked);
    *journal.evidence.borrow_mut() = Some(RecordingSemanticInventory::default().evidence);

    handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal: &journal,
            semantic_inventory: &RecordingSemanticInventory::default(),
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
    .expect("matching blocked CREATE recovery")
    .expect("automatic DDL outcome");

    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "RECOVER_BLOCKED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
}

#[test]
fn prepared_restart_with_pre_state_blocks_without_replay_or_checkpoint() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let executor = TransactionRecordingExecutor::with_operations(operations.clone());
    let mut applier = crate::row::RowApplier::new(executor);
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE INDEX idx_accounts_handle ON accounts (handle)".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Prepared);
    *journal.evidence.borrow_mut() = Some(RecordingSemanticInventory::default().evidence);
    let semantic_inventory = RecordingSemanticInventory {
        observed_state: "external-drift".to_string(),
        ..RecordingSemanticInventory::default()
    };

    let error = handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal: &journal,
            semantic_inventory: &semantic_inventory,
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
    .expect_err("ambiguous prepared state must block");

    assert!(
        error
            .to_string()
            .contains("semantic reconciliation blocked")
    );
    assert!(
        error
            .to_string()
            .contains("neither immutable pre-state nor expected post-state")
    );
    assert_eq!(operations.borrow().as_slice(), &["BLOCKED"]);
}

#[test]
fn automatic_ddl_checkpoint_predecessor_mismatch_rolls_back_before_journal_transition() {
    let executor =
        TransactionRecordingExecutor::with_locked_checkpoint(crate::checkpoint::Checkpoint {
            source_file: "mysqld-bin.000777".to_string(),
            source_position: 200,
            gtid: None,
            event_timestamp: 0,
            last_event: crate::checkpoint::LastEvent {
                event_type: "Rows".to_string(),
                description: "wrong predecessor".to_string(),
            },
        });
    let mut applier = crate::row::RowApplier::new(executor);
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE INDEX idx_accounts_handle ON accounts (handle)".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    let journal = RecordingDdlReplayJournal::default();
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Applied);

    let error = handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal: &journal,
            semantic_inventory: &RecordingSemanticInventory::default(),
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
    .expect_err("mismatched predecessor must block finalization");

    assert!(error.to_string().contains("predecessor mismatch"));
    assert_eq!(
        applier.executor().operations(),
        vec!["BEGIN", "LOCK_CHECKPOINT", "ROLLBACK"]
    );
}

#[test]
fn event_position_evidence_failure_persists_translation_pending_barrier() {
    let executor = TransactionRecordingExecutor::default();
    let mut applier = crate::row::RowApplier::new(executor);
    let journal = RecordingDdlReplayJournal::default();
    let semantic_inventory = RecordingSemanticInventory {
        capture_error: Some(
            "source semantic inventory is not event-position consistent".to_string(),
        ),
        ..RecordingSemanticInventory::default()
    };
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE INDEX idx_accounts_handle ON accounts (handle)".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let error = handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal: &journal,
            semantic_inventory: &semantic_inventory,
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
    .expect_err("unfenced source inventory must block checkpoint advancement");

    assert!(
        error
            .to_string()
            .contains("DDL transformation evidence unavailable")
    );
    assert_eq!(
        *journal.status.borrow(),
        Some(DdlReplayStatus::TranslationPending)
    );
    assert_eq!(
        journal.operations.borrow().as_slice(),
        &["TRANSLATION_PENDING"]
    );
    assert!(applier.executor().operations().is_empty());
}

#[test]
fn failed_supported_ddl_replay_does_not_checkpoint() {
    let executor = TransactionRecordingExecutor::failing();
    let mut applier = crate::row::RowApplier::new(executor);
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE INDEX idx_accounts_handle ON accounts (handle)".to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };

    let journal = RecordingDdlReplayJournal::default();
    let error = handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal: &journal,
            semantic_inventory: &RecordingSemanticInventory::default(),
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
    .expect_err("target DDL failure must stop replay");

    assert!(error.to_string().contains("failed transformed DDL"));
    assert_eq!(applier.executor().operations(), vec!["EXEC"]);
    assert_eq!(journal.operations.borrow().as_slice(), &["PREPARE"]);
    assert_eq!(*journal.status.borrow(), Some(DdlReplayStatus::Prepared));
}

#[test]
fn qualified_ddl_with_different_default_database_routes_to_translation_pending() {
    let state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "other_db".to_string(),
        sql_statement: "ALTER TABLE fixture_cdc . accounts ADD COLUMN handle varchar(64)"
            .to_string(),
    });

    let manual = manual_ddl_event(
        "production-source",
        "mysqld-bin.000777",
        &event_header(2, 180),
        &event,
        &state,
    );

    assert!(manual.is_some());
}

struct ClearsAbsentCtasTargetOnCreate<'a>(&'a RecordingSemanticInventory);

impl TargetExecutor for ClearsAbsentCtasTargetOnCreate<'_> {
    fn execute(
        &self,
        _statement: &crate::target::SqlStatement,
    ) -> Result<(), crate::target::TargetExecuteError> {
        self.0.observed_state_override.replace(None);
        Ok(())
    }
}

fn replay_replicated_ctas_fixture(
    applier: &mut crate::row::RowApplier<TransactionRecordingExecutor>,
    journal: &RecordingDdlReplayJournal,
    semantic_inventory: &RecordingSemanticInventory,
    checkpoint_store: &RecordingCheckpointStore,
    ddl: &DdlEvent,
    group: ReplicatedCreateGroup,
) -> Result<StructuredEventOutcome, ApplyBinlogError> {
    let mut query_event = replicated_ctas_query_event();
    if let BinlogEvent::QueryEvent(query) = &mut query_event {
        query.sql_statement = ddl.raw_sql.clone();
    }
    if group.has_primary_key {
        prepare_or_resume_replicated_ctas_table(
            applier.executor(),
            journal,
            semantic_inventory,
            ddl,
            &query_event,
        )?;
    } else {
        super::super::init::prepare_or_resume_keyless_replicated_ctas(
            journal,
            semantic_inventory,
            ddl,
            &query_event,
        )?;
    }
    let mut state = StructuredEventState::new(Some("globalcomix".into()));
    let mut target_transaction = TargetTransaction::default();
    let mut current_file = ddl.binlog_file.clone();
    ReplicatedCtasReplayContext {
        applier,
        schema_resolver: &FixtureSchemaResolver,
        state: &mut state,
        target_transaction: &mut target_transaction,
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
        checkpoint_store: Some(checkpoint_store),
        checkpoint_table: "cdc.stream_checkpoints",
        checkpoint_name: "source#server-id=3",
        journal,
        ddl_event: ddl,
        source_only: !group.has_primary_key,
    }
    .apply(group)
}

#[test]
fn prepared_source_only_keyless_ctas_resumes_and_checkpoints_at_xid() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let ddl = replicated_ctas_ddl();
    let checkpoint_store = RecordingCheckpointStore::new(std::rc::Rc::clone(&operations));
    journal.fail_mark_applied_once.set(true);
    let mut query_event = replicated_ctas_query_event();
    if let BinlogEvent::QueryEvent(query) = &mut query_event {
        query.sql_statement = ddl.raw_sql.clone();
    }
    let prepare_error = super::super::init::prepare_or_resume_keyless_replicated_ctas(
        &journal,
        &semantic_inventory,
        &ddl,
        &query_event,
    )
    .expect_err("simulate crash after durable prepare");
    assert!(
        prepare_error
            .to_string()
            .contains("fixture journal write failed")
    );
    assert_eq!(*journal.status.borrow(), Some(DdlReplayStatus::Prepared));
    let prepared_evidence = journal.evidence.borrow().clone().unwrap();
    semantic_inventory
        .observed_state_override
        .replace(Some(prepared_evidence.pre_state));
    let group = parse_replicated_create_group(&ddl, replicated_ctas_group_events())
        .expect("valid keyless CTAS group");
    assert!(!group.has_primary_key);
    let outcome = replay_replicated_ctas_fixture(
        &mut applier,
        &journal,
        &semantic_inventory,
        &checkpoint_store,
        &ddl,
        group,
    )
    .expect("resume prepared source-only CTAS");
    let evidence = journal
        .evidence
        .borrow()
        .clone()
        .expect("source-only evidence");

    assert_eq!(evidence.generated_sql, None);
    assert_eq!(evidence.pre_state, evidence.expected_post_state);
    assert!(
        evidence
            .canonical_ast
            .contains("replicated_ctas_source_only")
    );
    assert_eq!(
        outcome.resume_coordinate.as_ref().unwrap().position,
        u64::from(REPLICATED_CTAS_XID_END)
    );
    assert_eq!(
        applier.executor().saved_positions.borrow().as_slice(),
        &[u64::from(REPLICATED_CTAS_XID_END)]
    );
    assert_eq!(journal.status.borrow().unwrap(), DdlReplayStatus::Applied);
    assert_eq!(
        operations
            .borrow()
            .iter()
            .filter(|&&op| op == "EXEC")
            .count(),
        1
    );
    assert_eq!(operations.borrow().last(), Some(&"COMMIT"));
}

#[test]
fn applied_source_only_keyless_ctas_resumes_and_checkpoints_at_xid() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let ddl = replicated_ctas_ddl();
    let group = parse_replicated_create_group(&ddl, replicated_ctas_group_events())
        .expect("valid keyless CTAS group");
    let checkpoint_store = RecordingCheckpointStore::new(std::rc::Rc::clone(&operations));
    let mut query_event = replicated_ctas_query_event();
    if let BinlogEvent::QueryEvent(query) = &mut query_event {
        query.sql_statement = ddl.raw_sql.clone();
    }
    super::super::init::prepare_or_resume_keyless_replicated_ctas(
        &journal,
        &semantic_inventory,
        &ddl,
        &query_event,
    )
    .expect("prepare and apply source-only CTAS before simulated crash");
    assert_eq!(journal.status.borrow().unwrap(), DdlReplayStatus::Applied);
    let applied_evidence = journal.evidence.borrow().clone().unwrap();
    semantic_inventory
        .observed_state_override
        .replace(Some(applied_evidence.pre_state));

    let outcome = replay_replicated_ctas_fixture(
        &mut applier,
        &journal,
        &semantic_inventory,
        &checkpoint_store,
        &ddl,
        group,
    )
    .expect("resume applied source-only CTAS");

    assert_eq!(
        outcome.resume_coordinate.as_ref().unwrap().position,
        u64::from(REPLICATED_CTAS_XID_END)
    );
    assert_eq!(
        applier.executor().saved_positions.borrow().as_slice(),
        &[u64::from(REPLICATED_CTAS_XID_END)]
    );
    assert_eq!(operations.borrow().last(), Some(&"COMMIT"));
}

fn old_keyless_ctas_evidence(
    inventory: &RecordingSemanticInventory,
    ddl: &DdlEvent,
) -> super::super::super::ddl_semantics::DdlSemanticEvidence {
    super::super::super::ddl_semantics::DdlSemanticInventory::capture_evidence(
        inventory,
        &ddl.raw_sql,
        &ddl.binlog_file,
        ddl.event_end_position,
    )
    .expect("old image prepared evidence")
}

#[test]
fn prepared_keyless_ctas_from_old_image_recovers_and_checkpoints_at_xid() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let ddl = replicated_ctas_ddl();
    let group = parse_replicated_create_group(&ddl, replicated_ctas_group_events())
        .expect("valid keyless CTAS group");
    let old_evidence = old_keyless_ctas_evidence(&semantic_inventory, &ddl);
    semantic_inventory
        .observed_state_override
        .replace(Some(old_evidence.pre_state.clone()));
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Prepared);
    *journal.evidence.borrow_mut() = Some(old_evidence);
    let checkpoint_store = RecordingCheckpointStore::new(std::rc::Rc::clone(&operations));

    let outcome = replay_replicated_ctas_fixture(
        &mut applier,
        &journal,
        &semantic_inventory,
        &checkpoint_store,
        &ddl,
        group,
    )
    .expect("recover prepared keyless CTAS");
    let evidence = journal
        .evidence
        .borrow()
        .clone()
        .expect("source-only evidence");

    assert_eq!(journal.status.borrow().unwrap(), DdlReplayStatus::Applied);
    assert_eq!(evidence.generated_sql, None);
    assert_eq!(evidence.pre_state, evidence.expected_post_state);
    assert_eq!(
        outcome.resume_coordinate.as_ref().unwrap().position,
        u64::from(REPLICATED_CTAS_XID_END)
    );
    assert_eq!(
        applier.executor().saved_positions.borrow().as_slice(),
        &[u64::from(REPLICATED_CTAS_XID_END)]
    );
    let operations = operations.borrow();
    assert!(
        operations.iter().position(|op| *op == "BLOCKED")
            < operations.iter().position(|op| *op == "RECOVER_BLOCKED")
    );
    assert_eq!(operations.last(), Some(&"COMMIT"));
}

#[test]
fn blocked_keyless_ctas_from_old_image_recovers_and_checkpoints_at_xid() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let ddl = replicated_ctas_ddl();
    let group = parse_replicated_create_group(&ddl, replicated_ctas_group_events())
        .expect("valid keyless CTAS group");
    let old_evidence = old_keyless_ctas_evidence(&semantic_inventory, &ddl);
    semantic_inventory
        .observed_state_override
        .replace(Some(old_evidence.pre_state.clone()));
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Blocked);
    *journal.evidence.borrow_mut() = Some(old_evidence);
    let checkpoint_store = RecordingCheckpointStore::new(std::rc::Rc::clone(&operations));

    let outcome = replay_replicated_ctas_fixture(
        &mut applier,
        &journal,
        &semantic_inventory,
        &checkpoint_store,
        &ddl,
        group,
    )
    .expect("recover blocked keyless CTAS");

    assert_eq!(journal.status.borrow().unwrap(), DdlReplayStatus::Applied);
    assert_eq!(
        journal.evidence.borrow().as_ref().unwrap().generated_sql,
        None
    );
    assert_eq!(
        outcome.resume_coordinate.as_ref().unwrap().position,
        u64::from(REPLICATED_CTAS_XID_END)
    );
    assert_eq!(
        applier.executor().saved_positions.borrow().as_slice(),
        &[u64::from(REPLICATED_CTAS_XID_END)]
    );
    assert!(!operations.borrow().contains(&"BLOCKED"));
    assert_eq!(operations.borrow().last(), Some(&"COMMIT"));
}

#[test]
fn old_keyless_ctas_evidence_mismatch_fails_closed_without_checkpoint() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let ddl = replicated_ctas_ddl();
    let group = parse_replicated_create_group(&ddl, replicated_ctas_group_events())
        .expect("valid keyless CTAS group");
    let mut old_evidence = old_keyless_ctas_evidence(&semantic_inventory, &ddl);
    old_evidence.generated_sql = Some("CREATE TABLE unrelated (id INT)".to_string());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Prepared);
    *journal.evidence.borrow_mut() = Some(old_evidence.clone());
    let checkpoint_store = RecordingCheckpointStore::new(std::rc::Rc::clone(&operations));

    let error = replay_replicated_ctas_fixture(
        &mut applier,
        &journal,
        &semantic_inventory,
        &checkpoint_store,
        &ddl,
        group,
    )
    .expect_err("mismatched old evidence must block");

    assert!(matches!(error, ApplyBinlogError::DdlBlocked(_)));
    assert_eq!(journal.status.borrow().unwrap(), DdlReplayStatus::Prepared);
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&old_evidence));
    assert!(applier.executor().saved_positions.borrow().is_empty());
}

#[test]
fn old_keyless_ctas_with_present_target_fails_closed() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let ddl = replicated_ctas_ddl();
    let group = parse_replicated_create_group(&ddl, replicated_ctas_group_events())
        .expect("valid keyless CTAS group");
    let old_evidence = old_keyless_ctas_evidence(&semantic_inventory, &ddl);
    semantic_inventory
        .observed_state_override
        .replace(Some(old_evidence.expected_post_state.clone()));
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Blocked);
    *journal.evidence.borrow_mut() = Some(old_evidence.clone());
    let checkpoint_store = RecordingCheckpointStore::new(std::rc::Rc::clone(&operations));

    let error = replay_replicated_ctas_fixture(
        &mut applier,
        &journal,
        &semantic_inventory,
        &checkpoint_store,
        &ddl,
        group,
    )
    .expect_err("a present target must block source-only recovery");

    assert!(matches!(error, ApplyBinlogError::DdlBlocked(_)));
    assert_eq!(journal.status.borrow().unwrap(), DdlReplayStatus::Blocked);
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&old_evidence));
    assert!(applier.executor().saved_positions.borrow().is_empty());
    assert!(operations.borrow().is_empty());
}

#[test]
fn keyed_replicated_ctas_create_failure_stays_prepared_and_retries_at_xid() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let mut ddl = replicated_ctas_ddl();
    ddl.raw_sql.pop();
    ddl.raw_sql.push_str(", PRIMARY KEY (`id`)) ENGINE=InnoDB");
    let mut query_event = replicated_ctas_query_event();
    if let BinlogEvent::QueryEvent(query) = &mut query_event {
        query.sql_statement = ddl.raw_sql.clone();
    }
    let failed_executor = TransactionRecordingExecutor::failing();

    let error = super::super::init::prepare_or_resume_replicated_ctas_table(
        &failed_executor,
        &journal,
        &semantic_inventory,
        &ddl,
        &query_event,
    )
    .expect_err("target CREATE error must stop this attempt");
    let recorded = journal
        .evidence
        .borrow()
        .clone()
        .expect("prepared evidence");

    assert!(matches!(error, ApplyBinlogError::DdlBlocked(_)));
    assert_eq!(journal.status.borrow().unwrap(), DdlReplayStatus::Prepared);
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&recorded));
    assert_eq!(journal.operations.borrow().as_slice(), &["PROMOTE"]);
    semantic_inventory
        .observed_state_override
        .replace(Some(recorded.pre_state.clone()));
    super::super::init::prepare_or_resume_replicated_ctas_table(
        &ClearsAbsentCtasTargetOnCreate(&semantic_inventory),
        &journal,
        &semantic_inventory,
        &ddl,
        &query_event,
    )
    .expect("retry CREATE for an absent target after the failure clears");
    assert_eq!(journal.status.borrow().unwrap(), DdlReplayStatus::Applied);

    let group = parse_replicated_create_group(&ddl, replicated_ctas_group_events())
        .expect("valid keyed CTAS group");
    let checkpoint_store = RecordingCheckpointStore::new(std::rc::Rc::clone(&operations));
    let outcome = replay_replicated_ctas_fixture(
        &mut applier,
        &journal,
        &semantic_inventory,
        &checkpoint_store,
        &ddl,
        group,
    )
    .expect("retry keyed CTAS after CREATE failure clears");

    assert_eq!(journal.status.borrow().unwrap(), DdlReplayStatus::Applied);
    assert_eq!(
        outcome.resume_coordinate.as_ref().unwrap().position,
        u64::from(REPLICATED_CTAS_XID_END)
    );
    assert_eq!(
        applier.executor().saved_positions.borrow().as_slice(),
        &[u64::from(REPLICATED_CTAS_XID_END)]
    );
    assert_eq!(operations.borrow().last(), Some(&"COMMIT"));
}

#[test]
fn replicated_ctas_replays_rows_and_checkpoints_at_xid() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let mut ddl = replicated_ctas_ddl();
    ddl.raw_sql.pop();
    ddl.raw_sql.push_str(", PRIMARY KEY (`id`)) ENGINE=InnoDB");
    let group = parse_replicated_create_group(&ddl, replicated_ctas_group_events())
        .expect("valid keyed CTAS group");
    assert!(group.has_primary_key);
    let checkpoint_store = RecordingCheckpointStore::new(std::rc::Rc::clone(&operations));
    let outcome = replay_replicated_ctas_fixture(
        &mut applier,
        &journal,
        &semantic_inventory,
        &checkpoint_store,
        &ddl,
        group,
    )
    .expect("replay CTAS rows");

    assert_eq!(
        outcome.resume_coordinate.as_ref().unwrap().position,
        u64::from(REPLICATED_CTAS_XID_END)
    );
    assert_eq!(
        applier.executor().saved_positions.borrow().as_slice(),
        &[u64::from(REPLICATED_CTAS_XID_END)]
    );
    assert!(checkpoint_store.saved_positions().is_empty());
    assert_eq!(
        operations
            .borrow()
            .iter()
            .filter(|&&op| op == "EXEC")
            .count(),
        3
    );
}

#[test]
fn replicated_ctas_restart_after_create_replays_empty_table_and_rejects_nonempty_table() {
    let mut ddl = replicated_ctas_ddl();
    ddl.raw_sql.pop();
    ddl.raw_sql.push_str(", PRIMARY KEY (`id`)) ENGINE=InnoDB");
    let group = parse_replicated_create_group(&ddl, replicated_ctas_group_events())
        .expect("valid keyed CTAS group");
    assert!(group.has_primary_key);
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    let semantic_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let evidence = super::super::super::ddl_semantics::DdlSemanticInventory::capture_evidence(
        &semantic_inventory,
        &ddl.raw_sql,
        &ddl.binlog_file,
        ddl.event_end_position,
    )
    .expect("capture CTAS evidence");
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Prepared);
    *journal.evidence.borrow_mut() = Some(evidence.clone());
    let checkpoint_store = RecordingCheckpointStore::new(std::rc::Rc::clone(&operations));
    replay_replicated_ctas_fixture(
        &mut applier,
        &journal,
        &semantic_inventory,
        &checkpoint_store,
        &ddl,
        group,
    )
    .expect("resume after CREATE");
    assert_eq!(
        operations
            .borrow()
            .iter()
            .filter(|&&op| op == "EXEC")
            .count(),
        2
    );
    assert_eq!(
        applier.executor().saved_positions.borrow().as_slice(),
        &[u64::from(REPLICATED_CTAS_XID_END)]
    );
    assert!(checkpoint_store.saved_positions().is_empty());

    let blocked_operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let blocked_applier = crate::row::RowApplier::new(
        TransactionRecordingExecutor::with_operations(std::rc::Rc::clone(&blocked_operations)),
    );
    let blocked_journal =
        RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&blocked_operations));
    *blocked_journal.status.borrow_mut() = Some(DdlReplayStatus::Applied);
    let blocked_evidence =
        super::super::super::ddl_semantics::DdlSemanticInventory::capture_evidence(
            &semantic_inventory,
            &ddl.raw_sql,
            &ddl.binlog_file,
            ddl.event_end_position,
        )
        .expect("capture CTAS evidence");
    *blocked_journal.evidence.borrow_mut() = Some(blocked_evidence.clone());
    let nonempty_inventory = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        target_row_count: 1,
        create_observed_state: std::cell::RefCell::new(Some(
            blocked_evidence.expected_post_state.clone(),
        )),
        ..RecordingSemanticInventory::default()
    };
    let error = prepare_or_resume_replicated_ctas_table(
        blocked_applier.executor(),
        &blocked_journal,
        &nonempty_inventory,
        &ddl,
        &replicated_ctas_query_event(),
    )
    .expect_err("nonempty target blocks restart");
    assert!(error.to_string().contains("existing rows"));
    assert!(blocked_operations.borrow().is_empty());
}

#[test]
fn replicated_ctas_rejects_present_target_and_extra_table_before_execution() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        std::rc::Rc::clone(&operations),
    ));
    let journal = RecordingDdlReplayJournal::with_operations(std::rc::Rc::clone(&operations));
    *journal.status.borrow_mut() = Some(DdlReplayStatus::TranslationPending);
    let ddl = replicated_ctas_ddl();
    let present_inventory = RecordingSemanticInventory {
        present_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    };
    let error = prepare_or_resume_replicated_ctas_table(
        applier.executor(),
        &journal,
        &present_inventory,
        &ddl,
        &replicated_ctas_query_event(),
    )
    .expect_err("present destination blocks");
    assert!(error.to_string().contains("already exists"));
    assert!(operations.borrow().is_empty());

    let mut group = replicated_ctas_group_events();
    group.insert(
        1,
        (
            replicated_ctas_header(30, REPLICATED_CTAS_TABLE_MAP_START + 60),
            BinlogEvent::TableMapEvent(mysql_cdc::events::table_map_event::TableMapEvent {
                table_id: 1651,
                database_name: "globalcomix".into(),
                table_name: "other_table".into(),
                column_types: vec![3],
                column_metadata: vec![0],
                null_bitmap: vec![false],
                table_metadata: None,
            }),
        ),
    );
    assert!(parse_replicated_create_group(&ddl, group).is_err());
    assert!(operations.borrow().is_empty());
}

#[test]
fn mariadb_only_ddl_routes_to_translation_pending() {
    let state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: "CREATE SEQUENCE invoice_numbers".to_string(),
    });

    let manual = manual_ddl_event(
        "production-source",
        "mysqld-bin.000777",
        &event_header(2, 180),
        &event,
        &state,
    );

    assert!(manual.is_some());
}

const KG_FACET_TERMS_CREATE: &str =
    include_str!("../../../../fixtures/ddl/create-kg-facet-terms.sql");

/// The kg_facet_terms CREATE as journaled before the collation fix (recorded SQL named
/// `utf8mb4_uca1400_ai_ci`), plus the corrected evidence the current translator rebuilds.
fn blocked_uca1400_create() -> (
    super::super::super::ddl_semantics::DdlSemanticEvidence,
    super::super::super::ddl_semantics::DdlSemanticEvidence,
) {
    blocked_uca1400_create_from(KG_FACET_TERMS_CREATE)
}

fn blocked_uca1400_create_from(
    sql: &str,
) -> (
    super::super::super::ddl_semantics::DdlSemanticEvidence,
    super::super::super::ddl_semantics::DdlSemanticEvidence,
) {
    let corrected = RecordingSemanticInventory {
        absent_target_create_evidence: true,
        ..RecordingSemanticInventory::default()
    }
    .capture_evidence(sql, "mysqld-bin.003745", 420_076_496)
    .expect("fresh CREATE evidence");
    let mut recorded = corrected.clone();
    recorded.generated_sql = corrected
        .generated_sql
        .as_ref()
        .map(|sql| sql.replace("utf8mb4_0900_ai_ci", "utf8mb4_uca1400_ai_ci"));
    recorded.expected_post_state = corrected
        .expected_post_state
        .replace("utf8mb4_0900_ai_ci", "utf8mb4_uca1400_ai_ci");
    (recorded, corrected)
}

fn blocked_journal(
    operations: &std::rc::Rc<std::cell::RefCell<Vec<&'static str>>>,
    recorded: &super::super::super::ddl_semantics::DdlSemanticEvidence,
) -> RecordingDdlReplayJournal {
    let journal = RecordingDdlReplayJournal::with_operations(operations.clone());
    *journal.status.borrow_mut() = Some(DdlReplayStatus::Blocked);
    *journal.evidence.borrow_mut() = Some(recorded.clone());
    journal
}

fn observing(states: &[&str]) -> RecordingSemanticInventory {
    RecordingSemanticInventory {
        observed_state: "unexpected extra observation".to_string(),
        observed_sequence: std::cell::RefCell::new(
            states.iter().map(|state| state.to_string()).collect(),
        ),
        ..RecordingSemanticInventory::default()
    }
}

fn replay_blocked_create(
    journal: &RecordingDdlReplayJournal,
    inventory: &RecordingSemanticInventory,
    operations: &std::rc::Rc<std::cell::RefCell<Vec<&'static str>>>,
) -> Result<Option<StructuredEventOutcome>, ApplyBinlogError> {
    replay_blocked_create_sql(KG_FACET_TERMS_CREATE, journal, inventory, operations)
}

fn replay_blocked_create_sql(
    sql: &str,
    journal: &RecordingDdlReplayJournal,
    inventory: &RecordingSemanticInventory,
    operations: &std::rc::Rc<std::cell::RefCell<Vec<&'static str>>>,
) -> Result<Option<StructuredEventOutcome>, ApplyBinlogError> {
    let mut applier = crate::row::RowApplier::new(TransactionRecordingExecutor::with_operations(
        operations.clone(),
    ));
    let resolver = FixtureSchemaResolver;
    let mut state = StructuredEventState::new(Some("fixture_cdc".to_string()));
    let mut current_file = "mysqld-bin.000777".to_string();
    let mut transaction = TargetTransaction::default();
    let event = BinlogEvent::QueryEvent(QueryEvent {
        thread_id: 1,
        duration: 0,
        error_code: 0,
        status_variables: Vec::new(),
        database_name: "fixture_cdc".to_string(),
        sql_statement: sql.to_string(),
    });
    let mut context = StreamEventContext {
        schema_resolver: &resolver,
        state: &mut state,
        target_transaction: &mut transaction,
        checkpoint_store: Some(&NoopCheckpointStore),
        transaction_checkpoint_table: Some("cdc.stream_checkpoint"),
        transaction_checkpoint_name: Some("stream-binlog:test-source"),
        current_file: &mut current_file,
        group_config: TargetTransactionGroupConfig::default(),
    };
    handle_automatic_ddl_event(
        &mut applier,
        AutomaticDdlDependencies {
            journal,
            semantic_inventory: inventory,
            source_identity: "production-source",
        },
        AutomaticDdlInput {
            context: &mut context,
            header: &event_header(2, 180),
            event: &event,
        },
    )
}

#[test]
fn blocked_uca1400_create_with_absent_target_runs_corrected_create() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let (recorded, corrected) = blocked_uca1400_create();
    let journal = blocked_journal(&operations, &recorded);
    let inventory = observing(&[&recorded.pre_state, &corrected.expected_post_state]);

    replay_blocked_create(&journal, &inventory, &operations)
        .expect("corrected CREATE recovery")
        .expect("automatic DDL outcome");

    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "EXEC",
            "RECOVER_BLOCKED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&corrected));
    assert!(
        corrected
            .generated_sql
            .as_deref()
            .is_some_and(|sql| sql.ends_with("COLLATE=utf8mb4_0900_ai_ci"))
    );
    assert_eq!(*journal.status.borrow(), Some(DdlReplayStatus::Applied));
}

#[test]
fn restart_after_corrected_create_records_it_without_second_create() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let (recorded, corrected) = blocked_uca1400_create();
    let journal = blocked_journal(&operations, &recorded);
    let inventory = observing(&[&corrected.expected_post_state]);

    replay_blocked_create(&journal, &inventory, &operations)
        .expect("restart recovery")
        .expect("automatic DDL outcome");

    assert_eq!(
        operations.borrow().as_slice(),
        &[
            "RECOVER_BLOCKED",
            "BEGIN",
            "LOCK_CHECKPOINT",
            "EXEC",
            "CHECKPOINT",
            "COMMIT",
        ]
    );
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&corrected));
}

#[test]
fn blocked_uca1400_create_with_divergent_target_stays_blocked() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let (recorded, _) = blocked_uca1400_create();
    let journal = blocked_journal(&operations, &recorded);
    let inventory = observing(&[&recorded.expected_post_state]);

    let error = replay_blocked_create(&journal, &inventory, &operations)
        .expect_err("a table matching neither state must not be replayed");

    assert!(
        matches!(error, ApplyBinlogError::DdlBlocked(_)),
        "{error:?}"
    );
    assert!(operations.borrow().is_empty(), "{:?}", operations.borrow());
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&recorded));
    assert_eq!(*journal.status.borrow(), Some(DdlReplayStatus::Blocked));
}

#[test]
fn blocked_create_without_uca1400_sql_is_not_rerun() {
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let (_, corrected) = blocked_uca1400_create();
    let journal = blocked_journal(&operations, &corrected);
    let inventory = observing(&[&corrected.pre_state]);

    let error = replay_blocked_create(&journal, &inventory, &operations)
        .expect_err("SQL MySQL accepts is not retried");

    assert!(
        matches!(error, ApplyBinlogError::DdlBlocked(_)),
        "{error:?}"
    );
    assert!(operations.borrow().is_empty(), "{:?}", operations.borrow());
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&corrected));
}

#[test]
fn uca1400_table_comment_does_not_block_corrected_create_or_restart() {
    let sql = KG_FACET_TERMS_CREATE.trim_end().replace(
        "utf8mb4_uca1400_ai_ci",
        "utf8mb4_uca1400_ai_ci COMMENT='uca1400'",
    );
    let (recorded, corrected) = blocked_uca1400_create_from(&sql);
    assert!(
        corrected
            .generated_sql
            .as_deref()
            .is_some_and(|sql| sql.contains("COLLATE=utf8mb4_0900_ai_ci COMMENT='uca1400'")),
        "{corrected:?}"
    );

    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let journal = blocked_journal(&operations, &recorded);
    let inventory = observing(&[&recorded.pre_state, &corrected.expected_post_state]);
    replay_blocked_create_sql(&sql, &journal, &inventory, &operations)
        .expect("corrected CREATE recovery")
        .expect("automatic DDL outcome");
    assert_eq!(operations.borrow().first(), Some(&"EXEC"));
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&corrected));

    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let journal = blocked_journal(&operations, &recorded);
    let inventory = observing(&[&corrected.expected_post_state]);
    replay_blocked_create_sql(&sql, &journal, &inventory, &operations)
        .expect("restart recovery")
        .expect("automatic DDL outcome");
    assert_eq!(operations.borrow().first(), Some(&"RECOVER_BLOCKED"));
    assert_eq!(
        operations
            .borrow()
            .iter()
            .filter(|op| **op == "EXEC")
            .count(),
        1
    );
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&corrected));
}

#[test]
fn uca1400_text_in_comment_alone_does_not_rerun_blocked_create() {
    let sql = KG_FACET_TERMS_CREATE.trim_end().replace(
        "utf8mb4_uca1400_ai_ci",
        "utf8mb4_uca1400_ai_ci COMMENT='COLLATE=utf8mb4_uca1400_ai_ci'",
    );
    let (_, corrected) = blocked_uca1400_create_from(&sql);
    let operations = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    // Prepared with the corrected SQL, never executed, then marked blocked.
    let journal = blocked_journal(&operations, &corrected);
    let inventory = observing(&[&corrected.pre_state]);

    let error = replay_blocked_create_sql(&sql, &journal, &inventory, &operations)
        .expect_err("SQL MySQL accepts is not retried");

    assert!(
        matches!(error, ApplyBinlogError::DdlBlocked(_)),
        "{error:?}"
    );
    assert!(operations.borrow().is_empty(), "{:?}", operations.borrow());
    assert_eq!(journal.evidence.borrow().as_ref(), Some(&corrected));
    assert_eq!(*journal.status.borrow(), Some(DdlReplayStatus::Blocked));
}
