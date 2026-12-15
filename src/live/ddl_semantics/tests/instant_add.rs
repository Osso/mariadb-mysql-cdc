use super::super::transform::transform_production_alter_table_with_target;
use super::*;

const PASS_IT_ON_POSTS_INSTANT_ADD: &str =
    include_str!("../../../../fixtures/ddl/alter-pass-it-on-posts.sql");
const COMICS_ASSETS_FILES_NSFW_SCORE: &str =
    include_str!("../../../../fixtures/ddl/alter-comics-assets-files-nsfw-score.sql");
const RELEASES_INSTANT_ADD: &str = "/* inert */ ALTER TABLE releases ADD COLUMN free_read_start DATETIME NULL DEFAULT NULL, ADD COLUMN free_read_end DATETIME NULL DEFAULT NULL, ALGORITHM=INSTANT";

#[test]
fn instant_add_transforms_observed_releases_columns_and_derives_post_state() {
    let transformation = transform_production_alter_table(RELEASES_INSTANT_ADD)
        .expect("observed nullable DATETIME additions must transform");

    assert_eq!(
        transformation.target_sql.as_deref(),
        Some(
            "ALTER TABLE `releases` ADD COLUMN `free_read_start` DATETIME NULL DEFAULT NULL, ADD COLUMN `free_read_end` DATETIME NULL DEFAULT NULL, ALGORITHM=INSTANT"
        )
    );

    let target = target_snapshot("releases");
    let operation = parse_ddl_operation(RELEASES_INSTANT_ADD).expect("ALTER operation");
    let evidence = build_semantic_evidence(&operation, &target, &target)
        .expect("INSTANT additions must derive semantic evidence");
    let expected = expected_with_columns(
        &target,
        &[
            ("free_read_start", "datetime", "datetime", true, None),
            ("free_read_end", "datetime", "datetime", true, None),
        ],
    );

    assert_eq!(
        evidence.expected_post_state,
        super::super::canonical::observe_operation_state(&expected, &operation)
            .expect("expected releases state")
    );
}

#[test]
fn instant_add_supports_other_tables_and_single_or_mixed_modeled_columns() {
    let cases = [
        (
            "ALTER TABLE archive_entries ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, ALGORITHM=INSTANT",
            "ALTER TABLE `archive_entries` ADD COLUMN `indexed_at` DATETIME NULL DEFAULT NULL, ALGORITHM=INSTANT",
            "archive_entries",
            vec![("indexed_at", "datetime", "datetime", true, None)],
        ),
        (
            "ALTER TABLE comic_imports ADD COLUMN finished_at DATETIME NULL DEFAULT NULL, ADD COLUMN attempt_count SMALLINT UNSIGNED NULL DEFAULT NULL, ALGORITHM=INSTANT",
            "ALTER TABLE `comic_imports` ADD COLUMN `finished_at` DATETIME NULL DEFAULT NULL, ADD COLUMN `attempt_count` SMALLINT UNSIGNED NULL DEFAULT NULL, ALGORITHM=INSTANT",
            "comic_imports",
            vec![
                ("finished_at", "datetime", "datetime", true, None),
                ("attempt_count", "smallint unsigned", "smallint", true, None),
            ],
        ),
    ];

    for (source_sql, expected_sql, table, columns) in cases {
        let transformation = transform_production_alter_table(source_sql)
            .unwrap_or_else(|error| panic!("INSTANT ADD rejected for {table}: {error}"));
        assert_eq!(transformation.target_sql.as_deref(), Some(expected_sql));

        let target = target_snapshot(table);
        let operation = parse_ddl_operation(source_sql).expect("ALTER operation");
        let evidence = build_semantic_evidence(&operation, &target, &target)
            .unwrap_or_else(|error| panic!("semantic evidence failed for {table}: {error}"));
        let expected = expected_with_columns(&target, &columns);
        assert_eq!(
            evidence.expected_post_state,
            super::super::canonical::observe_operation_state(&expected, &operation)
                .expect("expected table state"),
            "{table}"
        );
    }
}

#[test]
fn pass_it_on_posts_instant_add_preserves_exact_alter_with_interleaved_comments() {
    let source = PASS_IT_ON_POSTS_INSTANT_ADD;
    let without_interior_comments = source
        .lines()
        .filter(|line| !line.starts_with("    -- "))
        .collect::<Vec<_>>()
        .join("\n");
    let expected = transform_production_alter_table(&without_interior_comments)
        .expect("the identical ALTER without interior comments is already supported");
    let actual = transform_production_alter_table(source)
        .expect("interleaved ordinary comments must not block the INSTANT ALTER");
    assert_eq!(actual, expected);
    assert_eq!(
        actual.target_sql.as_deref(),
        Some(concat!(
            "-- Apply before merging: PassItOnPostsManager reads and writes these columns on every post.\n",
            "ALTER TABLE `pass_it_on_posts` ",
            "ADD COLUMN `reason_status` TINYINT UNSIGNED NOT NULL DEFAULT 1 AFTER `reason`, ",
            "ADD COLUMN `reason_flag` VARCHAR(16) NULL DEFAULT NULL AFTER `reason_status`, ",
            "ADD COLUMN `reason_retry_time` DATETIME NULL DEFAULT NULL AFTER `reason_flag`, ",
            "ADD COLUMN `reason_check_attempts` TINYINT UNSIGNED NOT NULL DEFAULT 0 AFTER `reason_retry_time`, ",
            "ADD COLUMN `moderation` TINYINT UNSIGNED NOT NULL DEFAULT 0 AFTER `is_hidden`, ",
            "ALGORITHM=INSTANT",
        ))
    );
}

#[test]
fn guarded_instant_add_with_matching_positions_is_a_noop() {
    let target = pass_it_on_posts_after_instant_add();
    let sql = PASS_IT_ON_POSTS_INSTANT_ADD;

    let transformation = transform_production_alter_table_with_target(sql, &target)
        .expect("matching guarded additions must not require SQL");
    assert_eq!(transformation.target_sql, None);
    let operation = parse_ddl_operation(sql).unwrap();
    let evidence = build_semantic_evidence(&operation, &target, &target).unwrap();
    assert_eq!(evidence.pre_state, evidence.expected_post_state);
}

#[test]
fn guarded_instant_add_with_misplaced_moderation_blocks() {
    let mut target = pass_it_on_posts_after_instant_add();
    let columns = &mut target.inventory.tables[0].columns;
    let moderation = columns
        .iter()
        .position(|column| column.name == "moderation")
        .unwrap();
    columns[moderation..].rotate_left(1);
    for (index, column) in columns.iter_mut().enumerate() {
        column.ordinal_position = (index + 1) as u32;
    }

    let sql = PASS_IT_ON_POSTS_INSTANT_ADD;
    let error = transform_production_alter_table_with_target(sql, &target)
        .expect_err("misplaced moderation must block the ALTER instead of emitting SQL");
    assert!(error.contains("`moderation` position mismatch"), "{error}");
    let operation = parse_ddl_operation(sql).unwrap();
    let evidence_error = build_semantic_evidence(&operation, &target, &target).unwrap_err();
    assert_eq!(evidence_error, error);
}

#[test]
fn guarded_instant_add_resolves_repeated_after_anchors_in_clause_order() {
    let sql = "ALTER TABLE releases ADD COLUMN IF NOT EXISTS first_at DATETIME AFTER handle, \
               ADD COLUMN IF NOT EXISTS second_at DATETIME AFTER handle, ALGORITHM=INSTANT";
    let target = expected_with_columns(
        &target_snapshot("releases"),
        &[
            ("second_at", "datetime", "datetime", true, None),
            ("first_at", "datetime", "datetime", true, None),
        ],
    );
    let transformation = transform_production_alter_table_with_target(sql, &target).unwrap();
    assert_eq!(transformation.target_sql, None);
}

#[test]
fn instant_add_rejects_unsupported_options_clauses_and_comments() {
    for sql in [
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, ALGORITHM=INSTANT, LOCK=NONE",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, ALGORITHM=INSTANT, LOCK=SHARED",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, DROP COLUMN handle, ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, ADD INDEX idx_indexed_at (indexed_at), ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, ALTER COLUMN handle SET DEFAULT 'x', ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, MODIFY COLUMN handle VARCHAR(80), ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, ALGORITHM=DEFAULT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, ALGORITHM=INSTANT, ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME NULL DEFAULT NULL, LOCK=NONE",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME # inert\n NULL DEFAULT NULL, ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME /* inert */ NULL DEFAULT NULL, ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME /*!80000 NOT */ NULL DEFAULT NULL, ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME /*M!100000 NOT */ NULL DEFAULT NULL, ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME /*+ hint */ NULL DEFAULT NULL, ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN indexed_at DATETIME /* inert */ NULL DEFAULT NULL, ALGORITHM=INPLACE, LOCK=NONE",
        "ALTER TABLE releases ADD COLUMN IF NOT EXISTS indexed_at DATETIME AFTER handle, ADD COLUMN IF NOT EXISTS indexed_at DATETIME AFTER handle, ALGORITHM=INSTANT",
        "ALTER TABLE releases ADD COLUMN IF NOT EXISTS indexed_at DATETIME AFTER handle, ADD COLUMN IF NOT EXISTS Indexed_At DATETIME AFTER handle, ADD COLUMN extra_at DATETIME, ALGORITHM=INSTANT",
    ] {
        assert!(
            !supports_production_alter_table(sql),
            "admitted unsupported INSTANT ALTER: {sql}"
        );
        assert!(
            transform_production_alter_table(sql).is_err(),
            "transformed unsupported INSTANT ALTER: {sql}"
        );
    }
}

fn pass_it_on_posts_after_instant_add() -> SemanticSchemaSnapshot {
    let mut target = expected_with_columns(
        &target_snapshot("pass_it_on_posts"),
        &[
            ("reason", "varchar(255)", "varchar", true, None),
            (
                "reason_status",
                "tinyint unsigned",
                "tinyint",
                false,
                Some("1"),
            ),
            ("reason_flag", "varchar(16)", "varchar", true, None),
            ("reason_retry_time", "datetime", "datetime", true, None),
            (
                "reason_check_attempts",
                "tinyint unsigned",
                "tinyint",
                false,
                Some("0"),
            ),
            ("is_hidden", "tinyint unsigned", "tinyint", false, Some("0")),
            (
                "moderation",
                "tinyint unsigned",
                "tinyint",
                false,
                Some("0"),
            ),
            ("create_time", "datetime", "datetime", true, None),
        ],
    );
    let flag = target.inventory.tables[0]
        .columns
        .iter_mut()
        .find(|column| column.name == "reason_flag")
        .unwrap();
    flag.character_set = Some("utf8mb4".to_string());
    flag.collation = Some("utf8mb4_unicode_ci".to_string());
    target
}

fn target_snapshot(table_name: &str) -> SemanticSchemaSnapshot {
    let mut target = semantic_snapshot(0, None);
    target.inventory.tables[0].name = table_name.to_string();
    target.inventory.indexes.clear();
    target.table_runtime.clear();
    target
}

fn expected_with_columns(
    target: &SemanticSchemaSnapshot,
    additions: &[(&str, &str, &str, bool, Option<&str>)],
) -> SemanticSchemaSnapshot {
    let mut expected = target.clone();
    let columns = &mut expected.inventory.tables[0].columns;
    for (name, column_type, data_type, nullable, default_value) in additions {
        columns.push(ColumnInventory {
            name: (*name).to_string(),
            ordinal_position: columns.len() as u32 + 1,
            column_type: (*column_type).to_string(),
            data_type: (*data_type).to_string(),
            is_nullable: *nullable,
            character_set: None,
            collation: None,
            default_value: default_value.map(str::to_string),
            extra: String::new(),
            comment: String::new(),
            generated: None,
        });
    }
    expected
}

#[test]
fn comics_assets_files_nsfw_score_preserves_unsigned_decimal_comment_and_position() {
    let source = COMICS_ASSETS_FILES_NSFW_SCORE;
    let transformation = transform_production_alter_table(source)
        .expect("observed DECIMAL UNSIGNED INSTANT addition must transform");
    assert_eq!(
        transformation.target_sql.as_deref(),
        Some(concat!(
            "ALTER TABLE `comics_assets_files` ADD COLUMN `nsfw_score` DECIMAL(5,4) UNSIGNED NULL DEFAULT NULL ",
            "COMMENT 'Page NSFW scanner explicit probability 0-1; NULL not scanned or scanned before scores were stored' ",
            "AFTER `nsfw_verdict`, ALGORITHM=INSTANT",
        ))
    );

    let target = expected_with_columns(
        &target_snapshot("comics_assets_files"),
        &[
            ("nsfw_verdict", "tinyint unsigned", "tinyint", true, None),
            ("updated_at", "datetime", "datetime", true, None),
        ],
    );
    assert_eq!(
        transform_production_alter_table_with_target(source, &target),
        Ok(transformation)
    );
    let operation = parse_ddl_operation(source).expect("ALTER operation");
    let evidence = build_semantic_evidence(&operation, &target, &target)
        .expect("INSTANT DECIMAL UNSIGNED addition must derive semantic evidence");
    let mut expected = expected_with_columns(
        &target,
        &[("nsfw_score", "decimal(5,4) unsigned", "decimal", true, None)],
    );
    let columns = &mut expected.inventory.tables[0].columns;
    let mut added = columns.pop().unwrap();
    added.comment = "Page NSFW scanner explicit probability 0-1; NULL not scanned or scanned before scores were stored".to_string();
    let after = columns
        .iter()
        .position(|column| column.name == "nsfw_verdict")
        .unwrap();
    columns.insert(after + 1, added);
    for (index, column) in columns.iter_mut().enumerate() {
        column.ordinal_position = (index + 1) as u32;
    }
    assert_eq!(
        evidence.expected_post_state,
        super::super::canonical::observe_operation_state(&expected, &operation)
            .expect("expected comics_assets_files state")
    );
}
