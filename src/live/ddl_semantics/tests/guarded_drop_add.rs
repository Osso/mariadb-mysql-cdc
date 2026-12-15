use super::super::transform::transform_production_alter_table_with_target;
use super::*;

const HOT_TAKES_SPAM_CHECK: &str =
    include_str!("../../../../fixtures/ddl/alter-home-feed-hot-takes-spam-check.sql");

#[test]
fn mixed_guarded_drop_and_add_transforms_against_target_state() {
    assert!(supports_production_alter_table(HOT_TAKES_SPAM_CHECK));
    let target = hot_takes_with(&["text_flag", "text_flag_placeholder_remove_me"]);

    let transformation =
        transform_production_alter_table_with_target(HOT_TAKES_SPAM_CHECK, &target)
            .expect("present guarded drop and absent guarded add must transform");

    assert_eq!(
        transformation.target_sql.as_deref(),
        Some(concat!(
            "ALTER TABLE `home_feed_hot_takes` DROP COLUMN `text_flag_placeholder_remove_me`, ",
            "ADD COLUMN `spam_check` VARCHAR(16) NULL DEFAULT NULL ",
            "COMMENT 'Spam screen at post time: NULL not recorded, passed|basic|failed.' AFTER `text_flag`",
        ))
    );
    let operation = parse_ddl_operation(HOT_TAKES_SPAM_CHECK).unwrap();
    let evidence = build_semantic_evidence(&operation, &target, &target)
        .expect("mixed guarded ALTER must derive semantic evidence");
    let expected = hot_takes_with(&["text_flag", "spam_check"]);
    assert_eq!(
        evidence.expected_post_state,
        super::super::canonical::observe_operation_state(&expected, &operation)
            .expect("expected post-drop, post-add state")
    );
}

#[test]
fn guarded_drop_with_remaining_column_and_present_add_blocks() {
    let target = hot_takes_with(&["text_flag", "text_flag_placeholder_remove_me", "spam_check"]);

    let error = transform_production_alter_table_with_target(HOT_TAKES_SPAM_CHECK, &target)
        .expect_err("partial guarded state must block instead of emitting an unguarded ADD");

    assert!(error.contains("dropped column remains"), "{error}");
}

#[test]
fn drop_and_readd_emits_sql_even_with_converged_schema() {
    let target = hot_takes_with(&["text_flag"]);
    for drop in ["text_flag", "IF EXISTS text_flag", "TEXT_FLAG"] {
        let sql = format!(
            "ALTER TABLE home_feed_hot_takes DROP COLUMN {drop}, ADD COLUMN text_flag VARCHAR(16) NULL"
        );
        let evidence = assert_drop_and_readd_sql(
            &sql,
            &target,
            &target,
            "ALTER TABLE `home_feed_hot_takes` DROP COLUMN `text_flag`, ADD COLUMN `text_flag` VARCHAR(16) NULL DEFAULT NULL",
        );
        assert_eq!(evidence.pre_state, evidence.expected_post_state, "{sql}");
    }
}

#[test]
fn guarded_readd_of_present_column_emits_only_drop() {
    for drop in ["text_flag", "IF EXISTS TEXT_FLAG"] {
        let sql = format!(
            "ALTER TABLE home_feed_hot_takes DROP COLUMN {drop}, ADD COLUMN IF NOT EXISTS Text_Flag VARCHAR(16) NULL"
        );
        let evidence = assert_drop_and_readd_sql(
            &sql,
            &hot_takes_with(&["text_flag"]),
            &hot_takes_with(&[]),
            "ALTER TABLE `home_feed_hot_takes` DROP COLUMN `text_flag`",
        );
        assert_ne!(evidence.pre_state, evidence.expected_post_state, "{sql}");
    }
}

#[test]
fn drop_and_readd_keeps_source_order_and_add_spelling() {
    let sql = "ALTER TABLE home_feed_hot_takes DROP COLUMN IF EXISTS TEXT_FLAG, ADD COLUMN note VARCHAR(16) NULL, ADD COLUMN Text_Flag VARCHAR(16) NULL";
    assert_drop_and_readd_sql(
        sql,
        &hot_takes_with(&["text_flag"]),
        &hot_takes_with(&["note", "Text_Flag"]),
        "ALTER TABLE `home_feed_hot_takes` DROP COLUMN `text_flag`, ADD COLUMN `note` VARCHAR(16) NULL DEFAULT NULL, ADD COLUMN `Text_Flag` VARCHAR(16) NULL DEFAULT NULL",
    );
}

#[test]
fn drop_and_readd_omits_an_unrelated_converged_guarded_add() {
    let sql = "ALTER TABLE home_feed_hot_takes DROP COLUMN IF EXISTS text_flag, ADD COLUMN IF NOT EXISTS note VARCHAR(16) NULL, ADD COLUMN text_flag VARCHAR(16) NULL";
    let target = hot_takes_with(&["note", "text_flag"]);
    let evidence = assert_drop_and_readd_sql(
        sql,
        &target,
        &target,
        "ALTER TABLE `home_feed_hot_takes` DROP COLUMN `text_flag`, ADD COLUMN `text_flag` VARCHAR(16) NULL DEFAULT NULL",
    );
    assert_eq!(evidence.pre_state, evidence.expected_post_state);
}

#[test]
fn drop_and_readd_with_absent_guarded_drop_emits_only_add() {
    for add_guard in ["", "IF NOT EXISTS "] {
        let sql = format!(
            "ALTER TABLE home_feed_hot_takes DROP COLUMN IF EXISTS TEXT_FLAG, ADD COLUMN {add_guard}text_flag VARCHAR(16) NULL"
        );
        let evidence = assert_drop_and_readd_sql(
            &sql,
            &hot_takes_with(&[]),
            &hot_takes_with(&["text_flag"]),
            "ALTER TABLE `home_feed_hot_takes` ADD COLUMN `text_flag` VARCHAR(16) NULL DEFAULT NULL",
        );
        assert_ne!(evidence.pre_state, evidence.expected_post_state, "{sql}");
    }
}

#[test]
fn drop_and_readd_with_absent_unguarded_drop_fails() {
    let sql = "ALTER TABLE home_feed_hot_takes DROP COLUMN text_flag, ADD COLUMN text_flag VARCHAR(16) NULL";
    let target = hot_takes_with(&[]);
    let error = transform_production_alter_table_with_target(sql, &target).unwrap_err();
    assert!(error.contains("lacks `text_flag`"), "{error}");
    let operation = parse_ddl_operation(sql).unwrap();
    let error = build_semantic_evidence(&operation, &target, &target).unwrap_err();
    assert!(error.contains("lacks `text_flag`"), "{error}");
}

#[test]
fn reset_uses_pre_statement_guard_for_dropped_index() {
    let expected = hot_takes_with(&["d", "c"]);
    let mut target = expected.clone();
    let mut index = fixture_index(0);
    index.table = "home_feed_hot_takes".into();
    index.name = "ux".into();
    index.unique = true;
    index.columns[0].name = "d".into();
    index.columns[0].prefix_length = None;
    target.inventory.indexes.push(index);
    assert_drop_and_readd_sql(
        "ALTER TABLE home_feed_hot_takes DROP COLUMN c, ADD COLUMN c VARCHAR(16) NULL, DROP INDEX ux, ADD UNIQUE KEY IF NOT EXISTS ux (d)",
        &target,
        &expected,
        "ALTER TABLE `home_feed_hot_takes` DROP COLUMN `c`, ADD COLUMN `c` VARCHAR(16) NULL DEFAULT NULL, DROP INDEX `ux`",
    );
}

#[test]
fn guarded_add_then_drop_of_absent_column_keeps_add() {
    let sql = "ALTER TABLE home_feed_hot_takes ADD COLUMN IF NOT EXISTS c VARCHAR(16) NULL, DROP COLUMN IF EXISTS c";
    let absent = hot_takes_with(&[]);
    let present = hot_takes_with(&["c"]);
    assert_drop_and_readd_sql(
        sql,
        &absent,
        &present,
        "ALTER TABLE `home_feed_hot_takes` ADD COLUMN `c` VARCHAR(16) NULL DEFAULT NULL",
    );
    assert_drop_and_readd_sql(
        sql,
        &present,
        &absent,
        "ALTER TABLE `home_feed_hot_takes` DROP COLUMN `c`",
    );
}

#[test]
fn guarded_reset_deduplicates_case_variants_of_the_add() {
    assert_drop_and_readd_sql(
        "ALTER TABLE home_feed_hot_takes DROP COLUMN IF EXISTS c, ADD COLUMN IF NOT EXISTS c VARCHAR(16) NULL, ADD COLUMN IF NOT EXISTS C VARCHAR(16) NULL",
        &hot_takes_with(&[]),
        &hot_takes_with(&["c"]),
        "ALTER TABLE `home_feed_hot_takes` ADD COLUMN `c` VARCHAR(16) NULL DEFAULT NULL",
    );
}

#[test]
fn guarded_reset_deduplicates_index_and_drop_guards() {
    let target = hot_takes_with(&["d", "c"]);
    let mut expected = target.clone();
    let mut index = fixture_index(0);
    index.table = "home_feed_hot_takes".into();
    index.name = "ux".into();
    index.unique = true;
    index.columns[0].name = "d".into();
    index.columns[0].prefix_length = None;
    expected.inventory.indexes.push(index);
    assert_drop_and_readd_sql(
        "ALTER TABLE home_feed_hot_takes DROP COLUMN IF EXISTS c, DROP COLUMN IF EXISTS C, ADD COLUMN c VARCHAR(16) NULL, ADD UNIQUE KEY IF NOT EXISTS ux (d), DROP INDEX IF EXISTS UX, ADD UNIQUE KEY IF NOT EXISTS UX (c)",
        &target,
        &expected,
        "ALTER TABLE `home_feed_hot_takes` DROP COLUMN `c`, ADD COLUMN `c` VARCHAR(16) NULL DEFAULT NULL, ADD UNIQUE KEY `ux` (`d`)",
    );
}

#[test]
fn conflicting_key_types_stay_blocked() {
    let sql = "ALTER TABLE home_feed_hot_takes DROP COLUMN c, ADD COLUMN c VARCHAR(16) NULL, ADD KEY ux (d), ADD UNIQUE KEY IF NOT EXISTS UX (d)";
    let target = hot_takes_with(&["d", "c"]);
    let operation = parse_ddl_operation(sql).unwrap();
    assert!(transform_production_alter_table_with_target(sql, &target).is_err());
    assert!(build_semantic_evidence(&operation, &target, &target).is_err());
}

#[test]
fn reset_with_unmodeled_primary_key_drop_stays_blocked() {
    let sql = "ALTER TABLE home_feed_hot_takes DROP COLUMN c, ADD COLUMN c VARCHAR(16) NULL, DROP INDEX IF EXISTS `PRIMARY`";
    let target = hot_takes_with(&["c"]);
    let operation = parse_ddl_operation(sql).unwrap();
    assert!(transform_production_alter_table_with_target(sql, &target).is_err());
    assert!(build_semantic_evidence(&operation, &target, &target).is_err());
}

fn assert_drop_and_readd_sql(
    sql: &str,
    target: &SemanticSchemaSnapshot,
    expected: &SemanticSchemaSnapshot,
    expected_sql: &str,
) -> DdlSemanticEvidence {
    assert!(supports_production_alter_table(sql), "{sql}");
    let transformation = transform_production_alter_table_with_target(sql, target).unwrap();
    assert_eq!(
        transformation.target_sql.as_deref(),
        Some(expected_sql),
        "{sql}"
    );
    let operation = parse_ddl_operation(sql).unwrap();
    let evidence = build_semantic_evidence(&operation, target, target).unwrap();
    assert_eq!(
        evidence.expected_post_state,
        super::super::canonical::observe_operation_state(expected, &operation).unwrap(),
        "{sql}"
    );
    evidence
}

#[test]
fn guarded_drop_mixed_with_rename_or_unguarded_clauses_is_unsupported() {
    for sql in [
        "ALTER TABLE t DROP COLUMN IF EXISTS c, CHANGE COLUMN b c VARCHAR(16) NULL, ADD COLUMN IF NOT EXISTS b VARCHAR(16) NULL",
        "ALTER TABLE t RENAME COLUMN a TO b, DROP COLUMN IF EXISTS b, ADD COLUMN IF NOT EXISTS a VARCHAR(16) NULL",
        "ALTER TABLE t DROP COLUMN IF EXISTS old, ADD COLUMN IF NOT EXISTS a VARCHAR(16) NULL, ADD COLUMN b VARCHAR(16) NULL",
    ] {
        assert!(!supports_production_alter_table(sql), "{sql}");
    }
}

#[test]
fn guarded_drop_renders_target_column_spelling() {
    let sql = "ALTER TABLE home_feed_hot_takes DROP COLUMN IF EXISTS TEXT_FLAG";
    let target = hot_takes_with(&["text_flag"]);

    let transformation = transform_production_alter_table_with_target(sql, &target)
        .expect("present guarded drop must transform");

    assert_eq!(
        transformation.target_sql.as_deref(),
        Some("ALTER TABLE `home_feed_hot_takes` DROP COLUMN `text_flag`")
    );
}

#[test]
fn mixed_guarded_drop_and_add_already_applied_is_a_noop() {
    let target = hot_takes_with(&["text_flag", "spam_check"]);

    let transformation =
        transform_production_alter_table_with_target(HOT_TAKES_SPAM_CHECK, &target)
            .expect("applied guarded drop and add must not require SQL");

    assert_eq!(transformation.target_sql, None);
}

#[test]
fn mixed_guarded_drop_and_add_requires_target_state() {
    let error = transform_production_alter_table(HOT_TAKES_SPAM_CHECK)
        .expect_err("guarded DROP COLUMN must not be rendered blind");
    assert!(error.contains("requires target semantic state"), "{error}");
}

fn hot_takes_with(extra: &[&str]) -> SemanticSchemaSnapshot {
    let mut target = semantic_snapshot(0, None);
    target.inventory.indexes.clear();
    target.table_runtime.clear();
    let table = &mut target.inventory.tables[0];
    table.name = "home_feed_hot_takes".to_string();
    for name in extra {
        let (column_type, data_type, comment) = match *name {
            "text_flag_placeholder_remove_me" => ("int", "int", ""),
            "spam_check" => (
                "varchar(16)",
                "varchar",
                "Spam screen at post time: NULL not recorded, passed|basic|failed.",
            ),
            _ => ("varchar(16)", "varchar", ""),
        };
        let string = data_type == "varchar";
        table.columns.push(ColumnInventory {
            name: (*name).to_string(),
            ordinal_position: table.columns.len() as u32 + 1,
            column_type: column_type.to_string(),
            data_type: data_type.to_string(),
            is_nullable: true,
            character_set: string.then(|| "utf8mb4".to_string()),
            collation: string.then(|| "utf8mb4_unicode_ci".to_string()),
            default_value: None,
            extra: String::new(),
            comment: comment.to_string(),
            generated: None,
        });
    }
    target
}
