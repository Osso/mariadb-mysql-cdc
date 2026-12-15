use super::{
    affected_checks, find_table, validate_converged_addition,
    validate_guarded_instant_add_positions,
};
use crate::live::ddl_semantics::model::{
    ParsedAlterAlgorithm, ParsedAlterClause, ParsedAlterTableAst, SemanticSchemaSnapshot,
};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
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
            Self::Index(name) if name == "primary" => {
                return Err("guarded PRIMARY key ALTER is not modeled".into());
            }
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

fn added_object(clause: &ParsedAlterClause) -> Option<(AlterObject, bool)> {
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

fn dropped_object(clause: &ParsedAlterClause) -> Option<(AlterObject, bool)> {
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

fn repeats_addition(previous: &ParsedAlterClause, current: &ParsedAlterClause) -> bool {
    match (previous, current) {
        (ParsedAlterClause::AddColumn(_), ParsedAlterClause::AddColumn(_)) => true,
        (
            ParsedAlterClause::AddKey { index: left, .. },
            ParsedAlterClause::AddKey { index: right, .. },
        ) => left.unique == right.unique,
        _ => false,
    }
}

pub(in super::super) struct AlterReplayPlan {
    pub effective: Vec<usize>,
    pub converged_additions: Vec<usize>,
}

/// Resolve guards before applying any clauses. MariaDB also skips a guarded repeat
/// of an earlier retained ADD or DROP for the same object (and type for keys).
pub(in super::super) fn plan_alter_replay(
    target: &SemanticSchemaSnapshot,
    ast: &ParsedAlterTableAst,
) -> Result<AlterReplayPlan, String> {
    ast.validate_column_reset_scope()?;
    let dropped = ast
        .clauses
        .iter()
        .filter_map(dropped_object)
        .map(|(object, _)| object)
        .collect();
    let mut selection = GuardSelection {
        dropped,
        ..GuardSelection::default()
    };
    let mut effective = Vec::with_capacity(ast.clauses.len());
    for (position, clause) in ast.clauses.iter().enumerate() {
        let order = if let Some(addition) = added_object(clause) {
            selection
                .select_addition(ast, target, position, addition)?
                .then_some((position, true))
        } else if let Some(drop) = dropped_object(clause) {
            selection.select_drop(ast, target, position, drop)?
        } else {
            Some((position, true))
        };
        if let Some(order) = order {
            effective.push((order, position));
        }
    }
    effective.sort_unstable();
    let effective = effective
        .into_iter()
        .map(|(_, position)| position)
        .collect::<Vec<_>>();
    let converged_additions =
        validate_independent_guards(target, ast, &selection.independent_guards, &effective)?;
    Ok(AlterReplayPlan {
        effective,
        converged_additions,
    })
}

#[derive(Default)]
struct GuardSelection {
    dropped: HashSet<AlterObject>,
    additions: HashMap<AlterObject, usize>,
    effective_drops: HashSet<AlterObject>,
    independent_guards: HashMap<AlterObject, (usize, bool)>,
}

impl GuardSelection {
    fn select_addition(
        &mut self,
        ast: &ParsedAlterTableAst,
        target: &SemanticSchemaSnapshot,
        position: usize,
        (object, guarded): (AlterObject, bool),
    ) -> Result<bool, String> {
        if guarded {
            let exists = object.exists(target, &ast.table)?;
            if !self.dropped.contains(&object) {
                self.independent_guards
                    .entry(object.clone())
                    .or_insert((position, exists));
            }
            if exists {
                return Ok(false);
            }
        }
        if let Some(&previous) = self.additions.get(&object) {
            if guarded && repeats_addition(&ast.clauses[previous], &ast.clauses[position]) {
                return Ok(false);
            }
            return Err(format!(
                "ALTER TABLE `{}` has conflicting additions for {object:?}",
                ast.table
            ));
        }
        self.additions.insert(object, position);
        Ok(true)
    }

    fn select_drop(
        &mut self,
        ast: &ParsedAlterTableAst,
        target: &SemanticSchemaSnapshot,
        position: usize,
        (object, guarded): (AlterObject, bool),
    ) -> Result<Option<(usize, bool)>, String> {
        let duplicate = self.effective_drops.contains(&object);
        if guarded && (duplicate || !object.exists(target, &ast.table)?) {
            return Ok(None);
        }
        if duplicate {
            return Err(format!(
                "ALTER TABLE `{}` has conflicting drops for {object:?}",
                ast.table
            ));
        }
        // Both engines remove the old object before inserting its replacement.
        let order = self.additions.get(&object).copied().unwrap_or(position);
        self.effective_drops.insert(object);
        Ok(Some((order, false)))
    }
}

fn validate_independent_guards(
    target: &SemanticSchemaSnapshot,
    ast: &ParsedAlterTableAst,
    guards: &HashMap<AlterObject, (usize, bool)>,
    effective: &[usize],
) -> Result<Vec<usize>, String> {
    let present = guards.values().filter(|(_, exists)| *exists).count();
    if present == 0 {
        return Ok(Vec::new());
    }
    if present != guards.len() {
        return Err(format!(
            "guarded ALTER TABLE target `{}` has partial pre-state",
            ast.table
        ));
    }
    validate_converged_drops(ast, effective)?;
    if ast.algorithm == Some(ParsedAlterAlgorithm::Instant) {
        validate_guarded_instant_add_positions(target, ast)?;
    }
    let mut final_state = target.clone();
    let mut positions = guards
        .values()
        .map(|&(position, _)| position)
        .collect::<Vec<_>>();
    positions.sort_unstable();
    for &position in &positions {
        validate_converged_addition(&mut final_state, ast, &ast.clauses[position])?;
    }
    if final_state != *target {
        return Err("guarded ALTER additions exist but final state is partial".into());
    }
    Ok(positions)
}

fn validate_converged_drops(ast: &ParsedAlterTableAst, effective: &[usize]) -> Result<(), String> {
    let added: HashSet<_> = ast
        .clauses
        .iter()
        .filter_map(added_object)
        .map(|(object, _)| object)
        .collect();
    for &position in effective {
        let Some((object, true)) = dropped_object(&ast.clauses[position]) else {
            continue;
        };
        if added.contains(&object) {
            continue;
        }
        let kind = match object {
            AlterObject::Column(_) => "column",
            AlterObject::Index(_) => "index",
            AlterObject::Check(_) => unreachable!("CHECK drops are not modeled"),
        };
        return Err(format!(
            "guarded ALTER final additions exist but dropped {kind} remains"
        ));
    }
    Ok(())
}
