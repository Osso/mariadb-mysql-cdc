// Bounded stored generated-column grammar for CREATE and ADD COLUMN clauses.
//
// Admitted source form (MariaDB `PERSISTENT` or `STORED`, optional `GENERATED ALWAYS`):
//   TINYINT UNSIGNED AS (IF(<column> = <operand> [AND ...], <0..255>, NULL)) PERSISTENT
//   INT UNSIGNED AS (IF(`<column>` = <integer>, `<column>`, NULL)) PERSISTENT
//   VARCHAR(n) AS (COALESCE(<ordinary varchar column>, '')) PERSISTENT
use super::super::model::{
    GeneratedIfResult, GeneratedOperand, ParsedStoredGeneration, ParsedStoredIfExpression,
};
use super::{quote_identifier, require_identifier, tokens_match};

/// Parses the generation clause starting at `index` and returns the index after
/// `PERSISTENT`/`STORED`.
pub(super) fn parse_stored_generation(
    tokens: &[String],
    quoted: &[bool],
    mut index: usize,
    literals: &mut impl Iterator<Item = String>,
) -> Result<(ParsedStoredGeneration, usize), String> {
    if is_keyword(tokens, quoted, index, "GENERATED") {
        require_keyword(tokens, quoted, index + 1, "ALWAYS")?;
        index += 2;
    }
    for keyword in ["AS", "("] {
        require_keyword(tokens, quoted, index, keyword)?;
        index += 1;
    }
    let (expression, next) = if is_keyword(tokens, quoted, index, "COALESCE") {
        parse_coalesce_empty(tokens, quoted, index, literals)?
    } else {
        parse_if(tokens, quoted, index, literals)?
    };
    require_keyword(tokens, quoted, next, ")")?;
    let storage = next + 1;
    if !is_keyword(tokens, quoted, storage, "PERSISTENT")
        && !is_keyword(tokens, quoted, storage, "STORED")
    {
        return Err("generated column must be PERSISTENT or STORED".into());
    }
    Ok((expression, storage + 1))
}

fn parse_coalesce_empty(
    tokens: &[String],
    quoted: &[bool],
    index: usize,
    literals: &mut impl Iterator<Item = String>,
) -> Result<(ParsedStoredGeneration, usize), String> {
    for (offset, keyword) in [
        (0, "COALESCE"),
        (1, "("),
        (3, ","),
        (4, "<string>"),
        (5, ")"),
    ] {
        require_keyword(tokens, quoted, index + offset, keyword)?;
    }
    let column = require_identifier(tokens, index + 2, "COALESCE column")?;
    let literal = literals
        .next()
        .ok_or_else(|| "COALESCE literal is missing".to_string())?;
    if !literal.is_empty() {
        return Err("stored COALESCE admits only the empty literal".into());
    }
    Ok((ParsedStoredGeneration::CoalesceEmpty { column }, index + 6))
}

fn parse_if(
    tokens: &[String],
    quoted: &[bool],
    mut index: usize,
    literals: &mut impl Iterator<Item = String>,
) -> Result<(ParsedStoredGeneration, usize), String> {
    for keyword in ["IF", "("] {
        require_keyword(tokens, quoted, index, keyword)?;
        index += 1;
    }
    let first_reference_quoted = quoted.get(index) == Some(&true);
    let mut equalities = Vec::new();
    loop {
        let column = require_identifier(tokens, index, "generated expression column")?;
        require_keyword(tokens, quoted, index + 1, "=")?;
        let (operand, next) = parse_operand(tokens, quoted, index + 2, literals)?;
        equalities.push((column, operand));
        index = next;
        if !is_keyword(tokens, quoted, index, "AND") {
            break;
        }
        index += 1;
    }
    require_keyword(tokens, quoted, index, ",")?;
    let column_result_allowed = first_reference_quoted
        && matches!(equalities.as_slice(), [(_, GeneratedOperand::Integer(_))]);
    let then_value = parse_if_result(tokens, quoted, index + 1, column_result_allowed)?;
    index += 2;
    for keyword in [",", "NULL", ")"] {
        require_keyword(tokens, quoted, index, keyword)?;
        index += 1;
    }
    Ok((
        ParsedStoredGeneration::If(ParsedStoredIfExpression {
            equalities,
            then_value,
        }),
        index,
    ))
}

fn parse_if_result(
    tokens: &[String],
    quoted: &[bool],
    index: usize,
    column_result_allowed: bool,
) -> Result<GeneratedIfResult, String> {
    if quoted.get(index) == Some(&true) {
        if !column_result_allowed {
            return Err("generated IF column result requires one quoted integer column compared to an integer literal".into());
        }
        let column = require_identifier(tokens, index, "generated IF result column")?;
        return Ok(GeneratedIfResult::Column(column));
    }
    let value = parse_integer(tokens, quoted, index)?;
    let value = u8::try_from(value)
        .map_err(|_| format!("generated IF value {value} exceeds TINYINT UNSIGNED"))?;
    Ok(GeneratedIfResult::TinyInt(value))
}

fn parse_operand(
    tokens: &[String],
    quoted: &[bool],
    index: usize,
    literals: &mut impl Iterator<Item = String>,
) -> Result<(GeneratedOperand, usize), String> {
    if is_keyword(tokens, quoted, index, "<string>") {
        let value = literals
            .next()
            .ok_or_else(|| "generated expression literal is missing".to_string())?;
        if value.is_empty()
            || !value
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '_')
        {
            return Err(format!("unmodeled generated expression literal {value:?}"));
        }
        return Ok((GeneratedOperand::String(value), index + 1));
    }
    let value = parse_integer(tokens, quoted, index)?;
    Ok((GeneratedOperand::Integer(value), index + 1))
}

fn parse_integer(tokens: &[String], quoted: &[bool], index: usize) -> Result<u64, String> {
    let token = tokens
        .get(index)
        .ok_or_else(|| "generated expression integer is missing".to_string())?;
    let value = token
        .parse::<u64>()
        .map_err(|_| format!("generated expression operand {token} is not an integer"))?;
    if value.to_string() != *token || quoted.get(index) == Some(&true) {
        return Err(format!(
            "generated expression integer {token} is not canonical"
        ));
    }
    Ok(value)
}

/// MySQL DDL for the expression; string literals carry an explicit `_utf8mb4` introducer so
/// the stored expression does not depend on the connection character set.
pub(super) fn render_generation_sql(expression: &ParsedStoredGeneration) -> String {
    match expression {
        ParsedStoredGeneration::If(expression) => render_if_sql(expression),
        ParsedStoredGeneration::CoalesceEmpty { column } => {
            format!("COALESCE({}, _utf8mb4'')", quote_identifier(column))
        }
    }
}

fn render_if_sql(expression: &ParsedStoredIfExpression) -> String {
    let condition = expression
        .equalities
        .iter()
        .map(|(column, operand)| {
            let operand = match operand {
                GeneratedOperand::String(value) => format!("_utf8mb4'{value}'"),
                GeneratedOperand::Integer(value) => value.to_string(),
            };
            format!("{} = {operand}", quote_identifier(column))
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    let result = render_if_result(&expression.then_value);
    format!("IF({condition}, {result}, NULL)")
}

fn render_if_result(result: &GeneratedIfResult) -> String {
    match result {
        GeneratedIfResult::TinyInt(value) => value.to_string(),
        GeneratedIfResult::Column(column) => quote_identifier(column),
    }
}

/// Modeled `GENERATION_EXPRESSION`; native COALESCE normalization needs server proof.
pub(crate) fn mysql_generation_expression(expression: &ParsedStoredGeneration) -> String {
    match expression {
        ParsedStoredGeneration::If(expression) => mysql_if_expression(expression),
        ParsedStoredGeneration::CoalesceEmpty { column } => {
            format!("coalesce({},_utf8mb4\\'\\')", quote_identifier(column))
        }
    }
}

fn mysql_if_expression(expression: &ParsedStoredIfExpression) -> String {
    let predicates = expression
        .equalities
        .iter()
        .map(|(column, operand)| {
            let operand = match operand {
                GeneratedOperand::String(value) => format!("_utf8mb4\\'{value}\\'"),
                GeneratedOperand::Integer(value) => value.to_string(),
            };
            format!("({} = {operand})", quote_identifier(column))
        })
        .collect::<Vec<_>>();
    let condition = if predicates.len() == 1 {
        predicates[0].clone()
    } else {
        format!("({})", predicates.join(" and "))
    };
    let result = render_if_result(&expression.then_value);
    format!("if({condition},{result},NULL)")
}

pub(crate) fn referenced_columns(expression: &ParsedStoredGeneration) -> Vec<&str> {
    match expression {
        ParsedStoredGeneration::If(expression) => {
            let then_column = match &expression.then_value {
                GeneratedIfResult::TinyInt(_) => None,
                GeneratedIfResult::Column(column) => Some(column.as_str()),
            };
            expression
                .equalities
                .iter()
                .map(|(column, _)| column.as_str())
                .chain(then_column)
                .collect()
        }
        ParsedStoredGeneration::CoalesceEmpty { column } => vec![column.as_str()],
    }
}

fn is_keyword(tokens: &[String], quoted: &[bool], index: usize, keyword: &str) -> bool {
    tokens_match(tokens, index, keyword) && quoted.get(index) != Some(&true)
}

fn require_keyword(
    tokens: &[String],
    quoted: &[bool],
    index: usize,
    keyword: &str,
) -> Result<(), String> {
    if is_keyword(tokens, quoted, index, keyword) {
        return Ok(());
    }
    Err(format!(
        "expected {keyword} in generated column, found {:?}",
        tokens.get(index)
    ))
}
