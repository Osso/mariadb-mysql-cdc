use super::{
    affected_checks, find_table, validate_converged_addition,
    validate_guarded_instant_add_positions,
};
use crate::live::ddl_semantics::model::{
    ParsedAlterAlgorithm, ParsedAlterClause, ParsedAlterTableAst, SemanticSchemaSnapshot,
};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Eq, Hash, PartialEq)]
enum AlterObject {
    Column(String),
    Index(String),
    Check(String),
}

impl AlterObject {
    fn column(name: &str) -> Self {
        Self::Column(name.to_ascii_lowercase())
    }

    fn index(name: &str) -> Self {
        Self::Index(name.to_ascii_lowercase())
    }

    fn exists(&self, target: &SemanticSchemaSnapshot, table: &str) -> Result<bool, String> {
        Ok(match self {
            Self::Column(name) => find_table(target, table)
                .ok_or_else(|| format!("ALTER TABLE target `{table}` is missing"))?
                .columns
                .iter()
                .any(|column| column.name.eq_ignore_ascii_case(name)),
            Self::Index(name) => target
                .inventory
                .indexes
                .iter()
                .any(|index| index.table == table && index.name.eq_ignore_ascii_case(name)),
            Self::Check(name) => affected_checks(target, table)?
                .iter()
                .any(|(existing, _, _)| existing == name),
        })
    }
}

fn addition(clause: &ParsedAlterClause) -> Option<(AlterObject, bool)> {
    match clause {
        ParsedAlterClause::AddColumn(column) => {
            Some((AlterObject::column(&column.name), column.if_not_exists))
        }
        ParsedAlterClause::AddKey {
            index,
            if_not_exists,
        } => Some((AlterObject::index(&index.name), *if_not_exists)),
        ParsedAlterClause::AddCheck {
            constraint,
            if_not_exists,
        } => Some((AlterObject::Check(constraint.name.clone()), *if_not_exists)),
        _ => None,
    }
}

fn drop(clause: &ParsedAlterClause) -> Option<(AlterObject, bool)> {
    match clause {
        ParsedAlterClause::DropColumn(column) => {
            Some((AlterObject::column(&column.name), column.if_exists))
        }
        ParsedAlterClause::DropIndex(index) => {
            Some((AlterObject::index(&index.name), index.if_exists))
        }
        _ => None,
    }
}

fn maria_db_repeats_add(previous: &ParsedAlterClause, current: &ParsedAlterClause) -> bool {
    match (previous, current) {
        (ParsedAlterClause::AddColumn(_), ParsedAlterClause::AddColumn(_)) => true,
        (
            ParsedAlterClause::AddKey { index: left, .. },
            ParsedAlterClause::AddKey { index: right, .. },
        ) => left.unique == right.unique,
        _ => false,
    }
}

/// Resolve guards before applying any clauses. MariaDB also skips a guarded repeat
/// of an earlier retained ADD or DROP for the same object (and type for keys).
pub(in super::super) fn effective_alter_clauses(
    target: &SemanticSchemaSnapshot,
    ast: &ParsedAlterTableAst,
) -> Result<Vec<usize>, String> {
    let dropped: HashSet<_> = ast
        .clauses
        .iter()
        .filter_map(|clause| drop(clause).map(|(object, _)| object))
        .collect();
    let mut additions = HashMap::new();
    let mut drops = HashSet::new();
    let mut independent_guards = HashMap::new();
    let mut effective = Vec::with_capacity(ast.clauses.len());
    let mut early_drops = HashMap::new();
    for (position, clause) in ast.clauses.iter().enumerate() {
        if let Some((object, guarded)) = addition(clause) {
            let exists = guarded && object.exists(target, &ast.table)?;
            if guarded && !dropped.contains(&object) {
                independent_guards
                    .entry(object.clone())
                    .or_insert((position, exists));
            }
            if exists || !record_addition(ast, &mut additions, object, position, guarded)? {
                continue;
            }
        }
        if let Some((object, guarded)) = drop(clause) {
            if guarded && (!object.exists(target, &ast.table)? || drops.contains(&object)) {
                continue;
            }
            // Both engines remove the old object before inserting its replacement.
            if let Some(&add_position) = additions.get(&object) {
                early_drops.insert(position, add_position);
            }
            if !drops.insert(object) {
                return Err(format!("ALTER TABLE `{}` has conflicting drops", ast.table));
            }
        }
        effective.push(position);
    }
    effective.sort_by_key(|index| match early_drops.get(index) {
        Some(add_position) => (*add_position, false),
        None => (*index, true),
    });
    validate_independent_guards(target, ast, &independent_guards, &effective)?;
    Ok(effective)
}

fn record_addition(
    ast: &ParsedAlterTableAst,
    additions: &mut HashMap<AlterObject, usize>,
    object: AlterObject,
    position: usize,
    guarded: bool,
) -> Result<bool, String> {
    if let Some(&previous) = additions.get(&object) {
        if guarded && maria_db_repeats_add(&ast.clauses[previous], &ast.clauses[position]) {
            return Ok(false);
        }
        return Err(format!(
            "ALTER TABLE `{}` has conflicting additions",
            ast.table
        ));
    }
    additions.insert(object, position);
    Ok(true)
}

fn validate_independent_guards(
    target: &SemanticSchemaSnapshot,
    ast: &ParsedAlterTableAst,
    guards: &HashMap<AlterObject, (usize, bool)>,
    effective: &[usize],
) -> Result<(), String> {
    let present = guards.values().filter(|(_, exists)| *exists).count();
    if present == 0 {
        return Ok(());
    }
    if present != guards.len() {
        return Err(format!(
            "guarded ALTER TABLE target `{}` has partial pre-state",
            ast.table
        ));
    }
    for &position in effective {
        match &ast.clauses[position] {
            ParsedAlterClause::DropColumn(column)
                if column.if_exists && !ast.adds_column(&column.name) =>
            {
                return Err(
                    "guarded ALTER final additions exist but dropped column remains".into(),
                );
            }
            ParsedAlterClause::DropIndex(index) if index.if_exists => {
                let object = AlterObject::index(&index.name);
                let paired = ast
                    .clauses
                    .iter()
                    .any(|clause| matches!(addition(clause), Some((added, _)) if added == object));
                if !paired {
                    return Err(
                        "guarded ALTER final additions exist but dropped index remains".into(),
                    );
                }
            }
            _ => (),
        }
    }
    if ast.algorithm == Some(ParsedAlterAlgorithm::Instant) {
        validate_guarded_instant_add_positions(target, ast)?;
    }
    let mut final_state = target.clone();
    let mut positions = guards
        .values()
        .map(|&(position, _)| position)
        .collect::<Vec<_>>();
    positions.sort_unstable();
    for position in positions {
        validate_converged_addition(&mut final_state, ast, &ast.clauses[position])?;
    }
    if final_state != *target {
        return Err("guarded ALTER additions exist but final state is partial".into());
    }
    Ok(())
}
