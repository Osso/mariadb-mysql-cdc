use super::store::journal_source_identity_pattern;
use super::{DdlEvent, mysql_error};
use crate::live::ddl_semantics::{
    SOURCE_ONLY_CTAS_KIND, SOURCE_ONLY_CTAS_VERSION, canonical_absent_state, may_create_table_name,
};
use crate::mysql_support::quote_identifier_path;
use mysql::{Conn, prelude::Queryable};
use serde::Serialize;
use serde_json::Value;

#[derive(Debug, PartialEq, Serialize)]
pub struct SourceOnlyCreateProof {
    source_identity: String,
    binlog_file: String,
    event_start_position: u64,
}

#[derive(mysql::prelude::FromRow)]
struct HistoryRow {
    source_identity: String,
    binlog_file: String,
    event_start_position: u64,
    schema_name: String,
    status: String,
    transformation_version: String,
    raw_sql: String,
    generated_sql: Option<String>,
    canonical_ast: String,
    absent_no_op: bool,
}

pub(super) fn query_source_only_create(
    connection: &mut Conn,
    journal_table: &str,
    drop: &DdlEvent,
    table: &str,
) -> Result<Option<SourceOnlyCreateProof>, String> {
    let identity = drop_stream_identity(drop)?;
    let pattern = journal_source_identity_pattern(identity);
    let sql = source_only_history_sql(journal_table);
    let params = (
        canonical_absent_state(),
        &pattern,
        &pattern,
        &drop.source_identity,
        &drop.binlog_file,
        drop.event_start_position,
        table,
        table,
    );
    let mut rows = connection.exec_iter(sql, params).map_err(mysql_error)?;
    let history = rows.by_ref().map(|row| {
        let row = row.map_err(mysql_error)?;
        mysql::from_row_opt(row)
            .map_err(|error| format!("invalid source-only CREATE history: {error}"))
    });
    select_source_only_create(history, drop, identity, table)
}

fn drop_stream_identity(event: &DdlEvent) -> Result<&str, String> {
    split_event_identity(&event.source_identity)
        .filter(|(_, server_id)| *server_id == event.source_server_id)
        .map(|(identity, _)| identity)
        .ok_or_else(|| "DROP journal identity is missing its server ID suffix".into())
}

fn split_event_identity(identity: &str) -> Option<(&str, u32)> {
    let (stream_identity, server_id) = identity.rsplit_once("#server-id=")?;
    Some((stream_identity, server_id.parse().ok()?))
}

fn source_only_history_sql(journal_table: &str) -> String {
    let journal = quote_identifier_path(journal_table);
    format!(
        "SELECT source_identity,binlog_file,event_start_position,schema_name,status,transformation_version,\
         raw_sql,generated_sql,canonical_ast,\
         (CAST(pre_state AS BINARY) = CAST(? AS BINARY) AND CAST(expected_post_state AS BINARY) = CAST(pre_state AS BINARY)) AS absent_no_op \
         FROM {journal} WHERE source_identity LIKE ? ESCAPE '=' \
         AND CAST(source_identity AS BINARY) LIKE CAST(? AS BINARY) ESCAPE '=' \
         AND (source_identity,binlog_file,event_start_position) <> (?,?,?) \
         AND (LOCATE(LOWER(?), LOWER(raw_sql)) > 0 OR LOCATE(LOWER(?), LOWER(generated_sql)) > 0)"
    )
}

fn select_source_only_create(
    history: impl Iterator<Item = Result<HistoryRow, String>>,
    drop: &DdlEvent,
    stream_identity: &str,
    table: &str,
) -> Result<Option<SourceOnlyCreateProof>, String> {
    let Some((series, drop_sequence)) = split_binlog_file(&drop.binlog_file) else {
        return Ok(None);
    };
    let drop_coordinate = (drop_sequence, drop.event_start_position);
    let mut latest = None;
    for row in history {
        let row = row?;
        if !row.is_in_stream(stream_identity) {
            continue;
        }
        let proves_source_only =
            row.schema_name == drop.schema_name && row.is_source_only_create(table);
        let Some(coordinate) = row.coordinate_in(series) else {
            // A same-stream target conflict that cannot be ordered against the DROP voids the proof.
            if !proves_source_only && row.may_create_table(&drop.schema_name, table) {
                return Ok(None);
            }
            continue;
        };
        let relevant = if proves_source_only {
            coordinate < drop_coordinate
        } else {
            row.may_create_table(&drop.schema_name, table)
        };
        if !relevant {
            continue;
        }
        // A conflicting CREATE or RENAME wins at equal coordinates.
        let rank = (coordinate, !proves_source_only);
        if latest.as_ref().is_none_or(|(previous, _)| rank > *previous) {
            latest = Some((rank, proves_source_only.then(|| row.into_proof())));
        }
    }
    Ok(latest.and_then(|(_, proof)| proof))
}

fn split_binlog_file(file: &str) -> Option<(&str, u64)> {
    let (series, sequence) = file.rsplit_once('.')?;
    Some((series, sequence.parse().ok()?))
}

impl HistoryRow {
    fn is_in_stream(&self, stream_identity: &str) -> bool {
        split_event_identity(&self.source_identity)
            .is_some_and(|(row_identity, _)| row_identity == stream_identity)
    }

    fn coordinate_in(&self, series: &str) -> Option<(u64, u64)> {
        let (row_series, sequence) = split_binlog_file(&self.binlog_file)?;
        (row_series == series).then_some((sequence, self.event_start_position))
    }

    fn may_create_table(&self, schema: &str, table: &str) -> bool {
        let sql = self.generated_sql.as_deref().unwrap_or(&self.raw_sql);
        may_create_table_name(sql, table, self.schema_name.eq_ignore_ascii_case(schema))
    }

    fn into_proof(self) -> SourceOnlyCreateProof {
        SourceOnlyCreateProof {
            source_identity: self.source_identity,
            binlog_file: self.binlog_file,
            event_start_position: self.event_start_position,
        }
    }

    fn is_source_only_create(&self, table: &str) -> bool {
        let checkpointed = self.status == "checkpointed";
        let source_only =
            self.transformation_version == SOURCE_ONLY_CTAS_VERSION && self.generated_sql.is_none();
        if !checkpointed || !source_only || !self.absent_no_op {
            return false;
        }
        let Ok(ast) = serde_json::from_str::<Value>(&self.canonical_ast) else {
            return false;
        };
        ast["kind"].as_str() == Some(SOURCE_ONLY_CTAS_KIND)
            && ast["primary_object"].as_str() == Some(table)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn drop_event() -> DdlEvent {
        DdlEvent {
            source_identity: "fixture#server-id=1".into(),
            source_server_id: 1,
            binlog_file: "source-bin.000042".into(),
            event_start_position: 200,
            event_end_position: 300,
            schema_name: "comics".into(),
            raw_sql: "DROP TABLE backup".into(),
        }
    }

    fn create() -> HistoryRow {
        HistoryRow {
            source_identity: "fixture#server-id=2".into(),
            binlog_file: "source-bin.000041".into(),
            event_start_position: 1500,
            schema_name: "comics".into(),
            status: "checkpointed".into(),
            transformation_version: "replicated-ctas-source-only-v1".into(),
            raw_sql: "CREATE TABLE `backup` (`id` int NOT NULL)".into(),
            generated_sql: None,
            canonical_ast: json!({"kind":"replicated_ctas_source_only", "primary_object":"backup"})
                .to_string(),
            absent_no_op: true,
        }
    }

    fn select(rows: impl IntoIterator<Item = HistoryRow>) -> Option<SourceOnlyCreateProof> {
        select_for_drop(rows, &drop_event())
    }

    fn select_for_drop(
        rows: impl IntoIterator<Item = HistoryRow>,
        drop: &DdlEvent,
    ) -> Option<SourceOnlyCreateProof> {
        let identity = drop_stream_identity(drop).unwrap();
        select_source_only_create(rows.into_iter().map(Ok), drop, identity, "backup").unwrap()
    }

    #[test]
    fn source_only_drop_requires_exact_checkpointed_create_evidence() {
        assert_eq!(
            select([create()]),
            Some(SourceOnlyCreateProof {
                source_identity: "fixture#server-id=2".into(),
                binlog_file: "source-bin.000041".into(),
                event_start_position: 1500,
            })
        );
        assert_eq!(select([]), None);
        for row in [
            HistoryRow {
                transformation_version: "approved-source-only-create-group-v1".into(),
                ..create()
            },
            HistoryRow {
                canonical_ast: json!({"primary_object":"backup"}).to_string(),
                ..create()
            },
            HistoryRow {
                canonical_ast:
                    json!({"kind":"replicated_ctas_source_only", "primary_object":"Backup"})
                        .to_string(),
                ..create()
            },
            HistoryRow {
                schema_name: "other".into(),
                ..create()
            },
            HistoryRow {
                status: "applied".into(),
                ..create()
            },
            HistoryRow {
                absent_no_op: false,
                ..create()
            },
            HistoryRow {
                generated_sql: Some("CREATE TABLE backup (id INT)".into()),
                ..create()
            },
            HistoryRow {
                binlog_file: "source-bin.000043".into(),
                ..create()
            },
        ] {
            assert_eq!(select([row]), None);
        }
    }

    #[test]
    fn source_only_drop_requires_the_same_logical_stream() {
        let drop = DdlEvent {
            source_identity: "prod#server-id=1".into(),
            ..drop_event()
        };
        let other_stream = HistoryRow {
            source_identity: "prod#server-id=2#server-id=9".into(),
            ..create()
        };
        assert_eq!(select_for_drop([other_stream], &drop), None);

        let drop = DdlEvent {
            source_identity: "prod#server-id=2#server-id=1".into(),
            ..drop
        };
        let create = HistoryRow {
            source_identity: "prod#server-id=2#server-id=9".into(),
            ..create()
        };
        assert_eq!(
            select_for_drop([create], &drop).unwrap().source_identity,
            "prod#server-id=2#server-id=9"
        );
    }

    #[test]
    fn source_only_drop_rejects_later_create_or_rename_to_the_name() {
        for sql in [
            "CREATE TABLE backup (id INT PRIMARY KEY)",
            "CREATE TABLE IF NOT EXISTS BACKUP LIKE original",
            "RENAME TABLE stage TO first, other TO backup",
            "ALTER TABLE stage RENAME TO `backup`",
            "RENAME TABLE other.stage TO comics.backup",
            "/*!50000 CREATE TABLE backup (id INT) */",
        ] {
            let later = HistoryRow {
                binlog_file: "source-bin.000042".into(),
                event_start_position: 140,
                status: "translation_pending".into(),
                transformation_version: "translator-unavailable".into(),
                canonical_ast: String::new(),
                raw_sql: sql.into(),
                ..create()
            };
            assert_eq!(select([later, create()]), None, "{sql}");
        }
        let later = HistoryRow {
            binlog_file: "source-bin.000043".into(),
            generated_sql: Some("RENAME TABLE stage TO backup".into()),
            ..create()
        };
        assert_eq!(select([later, create()]), None);
    }

    #[test]
    fn source_only_drop_orders_history_by_numeric_binlog_sequence() {
        let drop = DdlEvent {
            binlog_file: "mysqld-bin.1000020".into(),
            ..drop_event()
        };
        let source_only_create = || HistoryRow {
            binlog_file: "mysqld-bin.100001".into(),
            ..create()
        };
        let rename = |binlog_file: &str| HistoryRow {
            binlog_file: binlog_file.into(),
            raw_sql: "RENAME TABLE stage TO backup".into(),
            transformation_version: "other".into(),
            ..create()
        };
        assert_eq!(
            select_for_drop([source_only_create(), rename("mysqld-bin.1000000")], &drop),
            None
        );
        assert_eq!(
            select_for_drop([rename("other-bin.1000000"), source_only_create()], &drop),
            None,
            "an unorderable same-stream RENAME must void the proof"
        );
        let unorderable_source_only_create = HistoryRow {
            binlog_file: "other-bin.1000000".into(),
            ..source_only_create()
        };
        let proof = select_for_drop(
            [unorderable_source_only_create, source_only_create()],
            &drop,
        );
        assert_eq!(proof.unwrap().binlog_file, "mysqld-bin.100001");
    }

    #[test]
    fn source_only_drop_ignores_later_ddl_that_cannot_create_the_name() {
        for sql in [
            "CREATE TABLE new_backup LIKE backup",
            "RENAME TABLE backup TO archived",
            "ALTER TABLE people ADD COLUMN backup INT",
            "DROP TABLE backup",
        ] {
            let later = HistoryRow {
                binlog_file: "source-bin.000042".into(),
                event_start_position: 140,
                transformation_version: "other".into(),
                raw_sql: sql.into(),
                ..create()
            };
            assert_eq!(select([later, create()]), select([create()]), "{sql}");
        }
    }
}
