use super::super::ddl_replay_journal::DdlFamily;
use crate::inventory::SchemaInventory;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DdlObjectKind {
    Table,
    Index,
    View,
    Procedure,
    Function,
    Event,
    Trigger,
}

impl DdlObjectKind {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Index => "index",
            Self::View => "view",
            Self::Procedure => "procedure",
            Self::Function => "function",
            Self::Event => "event",
            Self::Trigger => "trigger",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedIndexKeyPart {
    pub column: String,
    pub prefix_length: Option<u32>,
    pub order: String,
    pub collation: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedIndexAst {
    pub create: bool,
    pub name: String,
    pub table: String,
    pub unique: bool,
    pub index_type: String,
    pub visible: bool,
    pub comment: Option<String>,
    pub key_parts: Vec<ParsedIndexKeyPart>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedCreateColumnAst {
    pub name: String,
    pub column_type: String,
    pub nullable: bool,
    /// MySQL-rendered default: `NULL`, an integer, a quoted string, `CURRENT_TIMESTAMP[(6)]`,
    /// or the expression default `(_utf8mb4'...')` MySQL requires for TEXT columns.
    pub default_sql: Option<String>,
    pub auto_increment: bool,
    pub on_update_current_timestamp: bool,
    pub character_set: Option<String>,
    pub collation: Option<String>,
    /// Column `COMMENT` literal; empty when the source declares none.
    pub comment: String,
    pub generated: Option<ParsedStoredGeneration>,
}

/// A bounded CHECK predicate; legacy top-level disjunctions retain their list form.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CheckPredicate {
    IsNull {
        column: String,
    },
    JsonValid {
        column: String,
    },
    OctetLengthAtMost {
        column: String,
        limit: u64,
    },
    InStrings {
        column: String,
        values: Vec<String>,
    },
    StringEquals {
        column: String,
        value: String,
    },
    And {
        left: Box<Self>,
        right: Box<Self>,
    },
    Or {
        left: Box<Self>,
        right: Box<Self>,
    },
    /// Only equality between a string comparison and an IS NULL predicate is admitted.
    BooleanEquals {
        left: Box<Self>,
        right: Box<Self>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedCheckConstraintAst {
    pub name: String,
    pub disjuncts: Vec<CheckPredicate>,
}

/// A same-schema CREATE foreign key with ON DELETE CASCADE or RESTRICT and implicit RESTRICT
/// on update.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedCreateForeignKeyAst {
    pub name: String,
    pub columns: Vec<String>,
    pub referenced_table: String,
    pub referenced_columns: Vec<String>,
    pub delete_rule: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedCreateTableAst {
    pub name: String,
    pub if_not_exists: bool,
    pub columns: Vec<ParsedCreateColumnAst>,
    pub primary_key: Vec<String>,
    pub indexes: Vec<ParsedIndexAst>,
    pub check_constraints: Vec<ParsedCheckConstraintAst>,
    pub foreign_keys: Vec<ParsedCreateForeignKeyAst>,
    pub engine: String,
    pub character_set: Option<String>,
    pub collation: Option<String>,
    /// Table `COMMENT` option; empty when absent.
    pub comment: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedAddColumnAst {
    pub name: String,
    pub if_not_exists: bool,
    pub column_type: String,
    pub data_type: String,
    pub nullable: bool,
    /// Source literal default as MariaDB reports it (`0`, `{}`), or `None` for `NULL`.
    pub default_value: Option<String>,
    pub comment: String,
    pub after: Option<String>,
    pub first: bool,
    pub character_set: Option<String>,
    pub collation: Option<String>,
    /// Stored generation expression; `None` for an ordinary column.
    pub generated: Option<ParsedStoredGeneration>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GeneratedOperand {
    String(String),
    Integer(u64),
}

/// `IF(<column> = <operand> [AND ...], <then_value>, NULL)` stored generation expression.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedStoredIfExpression {
    pub equalities: Vec<(String, GeneratedOperand)>,
    pub then_value: GeneratedIfResult,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GeneratedIfResult {
    TinyInt(u8),
    Column(String),
}

/// Bounded stored expressions; never an arbitrary SQL expression.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParsedStoredGeneration {
    If(ParsedStoredIfExpression),
    CoalesceEmpty { column: String },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedDropColumnAst {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedDropIndexAst {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParsedAlterAlgorithm {
    Inplace,
    Instant,
    Copy,
}

impl ParsedAlterAlgorithm {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Inplace => "inplace",
            Self::Instant => "instant",
            Self::Copy => "copy",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParsedAlterLock {
    None,
    Shared,
}

impl ParsedAlterLock {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Shared => "shared",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParsedColumnDefault {
    String(String),
    Number(String),
    Null,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParsedAlterClause {
    AddColumn(ParsedAddColumnAst),
    ModifyColumn(ParsedAddColumnAst),
    ChangeColumn {
        old_name: String,
        column: ParsedAddColumnAst,
    },
    AlterColumnDefault {
        name: String,
        default: Option<ParsedColumnDefault>,
    },
    RenameColumn {
        old_name: String,
        new_name: String,
        if_exists: bool,
    },
    AddKey {
        index: ParsedIndexAst,
        if_not_exists: bool,
    },
    AddCheck {
        constraint: ParsedCheckConstraintAst,
        if_not_exists: bool,
    },
    AddForeignKey(ParsedCreateForeignKeyAst),
    DropColumn(ParsedDropColumnAst),
    DropIndex(ParsedDropIndexAst),
}

impl ParsedAlterClause {
    pub(super) fn added_json_alias(&self) -> Option<&str> {
        match self {
            Self::AddColumn(column) if column.data_type == "json" => Some(&column.name),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedAlterTableAst {
    pub table: String,
    pub clauses: Vec<ParsedAlterClause>,
    pub algorithm: Option<ParsedAlterAlgorithm>,
    pub lock: Option<ParsedAlterLock>,
}

impl ParsedAlterTableAst {
    pub(crate) fn needs_guarded_replay_plan(&self) -> bool {
        self.recreates_column()
            || self.clauses.iter().any(|clause| match clause {
                ParsedAlterClause::AddColumn(column) => column.if_not_exists,
                ParsedAlterClause::DropColumn(column) => column.if_exists,
                ParsedAlterClause::DropIndex(index) => index.if_exists,
                ParsedAlterClause::AddKey { if_not_exists, .. }
                | ParsedAlterClause::AddCheck { if_not_exists, .. } => *if_not_exists,
                _ => false,
            })
    }

    pub(super) fn adds_column(&self, name: &str) -> bool {
        self.clauses.iter().any(|clause| {
            matches!(clause, ParsedAlterClause::AddColumn(added)
                if added.name.eq_ignore_ascii_case(name))
        })
    }

    pub(crate) fn recreates_column(&self) -> bool {
        self.recreated_column().is_some()
    }

    fn recreated_column(&self) -> Option<&str> {
        self.clauses.iter().find_map(|clause| match clause {
            ParsedAlterClause::DropColumn(dropped) if self.adds_column(&dropped.name) => {
                Some(dropped.name.as_str())
            }
            _ => None,
        })
    }

    pub(super) fn validate_column_reset_scope(&self) -> Result<(), String> {
        let Some(name) = self.recreated_column() else {
            return Ok(());
        };
        let only_column_changes = self.clauses.iter().all(|clause| {
            matches!(
                clause,
                ParsedAlterClause::AddColumn(_)
                    | ParsedAlterClause::DropColumn(_)
                    | ParsedAlterClause::ModifyColumn(_)
                    | ParsedAlterClause::ChangeColumn { .. }
            )
        });
        if only_column_changes {
            return Ok(());
        }
        Err(format!(
            "DROP COLUMN `{name}` re-adds the same column in one ALTER"
        ))
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
pub(super) struct ColumnResetObservation {
    pub table: String,
    pub json_alias_columns: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DdlOperation {
    pub family: DdlFamily,
    pub object_kind: DdlObjectKind,
    pub primary_object: String,
    pub secondary_object: Option<String>,
    pub index_ast: Option<ParsedIndexAst>,
    pub create_table_ast: Option<ParsedCreateTableAst>,
    pub alter_table_ast: Option<ParsedAlterTableAst>,
    pub table_operation_ast: Option<super::table_operations::TableOperation>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TableRuntimeState {
    pub row_count: u64,
    pub auto_increment: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticSchemaSnapshot {
    pub inventory: SchemaInventory,
    pub table_runtime: BTreeMap<String, TableRuntimeState>,
    /// Only affected named ALTER CHECKs; empty entries prove captured absence.
    pub check_constraints: BTreeMap<String, Vec<(String, String, bool)>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DdlSemanticEvidence {
    pub transformation_version: String,
    pub generated_sql: Option<String>,
    pub canonical_ast: String,
    pub pre_state: String,
    pub expected_post_state: String,
}
