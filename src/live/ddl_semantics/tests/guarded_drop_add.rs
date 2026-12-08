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
    assert_ne!(evidence.pre_state, evidence.expected_post_state);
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
