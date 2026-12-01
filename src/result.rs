//! SurrealDB's JSON results as SpelaionDB's (ADR-056, point 3).
//!
//! `POST /sql` answers with one entry per statement it ran: `{"status": "OK", "result": …}` or
//! `{"status": "ERR", "result": "<message>", "kind": …}`. SpelaionDB's core sends one statement,
//! or one transaction (`BEGIN; …; COMMIT;`), per request ([`outcome`] says which entry stands
//! for it). A result becomes rows:
//!
//! - a list: one row per element, an object's fields as columns and anything else in a column
//!   `value`; an object (`INFO FOR …`, `RETURN {…}`, `SELECT … FROM ONLY`): one row; `NONE` or
//!   `NULL` (`LET`, `DEFINE`, `USE`…): no result; any other value: one row with a column
//!   `value`.
//! - The columns are `id` when the rows have it, then every field in the order it is first
//!   seen, at most [`MAX_FIELDS`] of them; the fields past that go, per row, into a last column
//!   `…` as a JSON object. The whole result arrives in one answer, so the columns are read from
//!   every row, not from the first ones.
//! - JSON carries only numbers, strings, booleans, lists and objects, so that is what a column
//!   can be: a column whose values are all integers is an integer, numbers with a fraction a
//!   float, booleans a boolean, strings text (SurrealDB writes a datetime, a decimal, a
//!   duration, a UUID and a record id as strings: they are text cells, as the server wrote
//!   them); lists and objects are JSON cells. A column whose values mix kinds is JSON too
//!   (`any`), so a column never changes type.
//! - Numbers keep the text the server wrote (`serde_json`'s `arbitrary_precision`): nothing is
//!   rounded through a float on its way to a cell.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, RecordBatch, StringBuilder,
};
use serde_json::{Map, Value};
use spelaion_driver_api::{ColumnMeta, DriverError, LogicalType, Result, ResultSchema};

/// How many fields become columns of their own; the rest go into the `…` column.
pub const MAX_FIELDS: usize = 256;

/// The column that holds, per row, the fields past [`MAX_FIELDS`].
pub const REST: &str = "…";

/// The column of a value that is not an object.
pub const VALUE: &str = "value";

/// What a request's answer comes to: the result of the statement that stands for it, or the
/// error that stopped it.
///
/// - The first error, if any entry failed: one that says why (a thrown error, a missing table)
///   before one that only says it was not run because of another (`NotExecuted`) or because
///   the transaction was cancelled (`Cancelled`), which is still the answer when it is all
///   there is (`BEGIN; …; CANCEL;`).
/// - Otherwise the last entry whose result is not `NULL`: in a transaction, `COMMIT`'s own
///   entry is `NULL`, and so is `BEGIN`'s; `NULL` when every entry is.
pub fn outcome(body: &[u8]) -> Result<Value> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|e| DriverError::Other(format!("the server's answer is not JSON: {e}")))?;
    let Value::Array(entries) = value else {
        return Err(DriverError::Other(
            "the server's answer is not a list of results".into(),
        ));
    };
    let failed: Vec<&Value> = entries
        .iter()
        .filter(|e| e.get("status").and_then(Value::as_str) != Some("OK"))
        .collect();
    let consequence = |e: &&Value| {
        matches!(
            e.pointer("/details/kind").and_then(Value::as_str),
            Some("NotExecuted" | "Cancelled")
        )
    };
    if let Some(first) = failed
        .iter()
        .find(|e| !consequence(e))
        .or_else(|| failed.first())
    {
        let message = match first.get("result") {
            Some(Value::String(s)) => s.clone(),
            Some(other) => other.to_string(),
            None => "the statement failed".to_string(),
        };
        return Err(DriverError::Database {
            code: first
                .get("kind")
                .and_then(Value::as_str)
                .map(str::to_string),
            message,
            detail: None,
            hint: None,
            position: None,
        });
    }
    Ok(entries
        .into_iter()
        .rev()
        .filter_map(|mut e| e.get_mut("result").map(Value::take))
        .find(|r| !r.is_null())
        .unwrap_or(Value::Null))
}

/// The rows of a result (see the module's comment); `None` when it has none to show.
pub fn rows(result: Value) -> Option<Vec<Map<String, Value>>> {
    let row = |item: Value| match item {
        Value::Object(map) => map,
        other => Map::from_iter([(VALUE.to_string(), other)]),
    };
    match result {
        Value::Null => None,
        Value::Array(items) => Some(items.into_iter().map(row).collect()),
        other => Some(vec![row(other)]),
    }
}

/// How a column is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    Int,
    Float,
    Text,
    Bool,
    Json,
}

impl Reader {
    fn logical(self) -> LogicalType {
        match self {
            Reader::Int => LogicalType::Int,
            Reader::Float => LogicalType::Float,
            Reader::Text => LogicalType::Text,
            Reader::Bool => LogicalType::Bool,
            Reader::Json => LogicalType::Json,
        }
    }
}

/// A value's reader and SurrealDB type name.
type Kind = (Reader, &'static str);

/// One value's reader and type, as far as JSON tells it.
fn kind(name: &str, value: &Value) -> Kind {
    match value {
        Value::Null => (Reader::Text, "any"),
        Value::Bool(_) => (Reader::Bool, "bool"),
        Value::Number(n) if n.as_i64().is_some() => (Reader::Int, "int"),
        // Past 64 bits: only a number written as text holds it exactly.
        Value::Number(n) if !n.to_string().contains(['.', 'e', 'E']) => (Reader::Text, "number"),
        Value::Number(_) => (Reader::Float, "float"),
        // A table's `id` is its record's id.
        Value::String(_) if name == "id" => (Reader::Text, "record"),
        Value::String(_) => (Reader::Text, "string"),
        Value::Array(_) => (Reader::Json, "array"),
        Value::Object(_) => (Reader::Json, "object"),
    }
}

/// The kind of a column that holds values of both kinds: integers with floats are floats,
/// strings of different kinds are text; anything else is JSON, `any`.
fn merged(a: Kind, b: Kind) -> Kind {
    if a == b {
        return a;
    }
    match (a.0, b.0) {
        (Reader::Int | Reader::Float, Reader::Int | Reader::Float) => (Reader::Float, "number"),
        (Reader::Text, Reader::Text) => (Reader::Text, "string"),
        _ => (Reader::Json, "any"),
    }
}

/// A result's columns: their names, with how each is read and its native type.
struct Column {
    name: String,
    reader: Reader,
    native: String,
}

/// The names of the columns, in order, and whether some fields went past [`MAX_FIELDS`].
fn names(records: &[Map<String, Value>]) -> (Vec<String>, bool) {
    let mut has_id = false;
    let mut fields: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut more = false;
    for record in records {
        for key in record.keys() {
            if key == "id" {
                has_id = true;
            } else if seen.contains(key.as_str()) {
            } else if fields.len() < MAX_FIELDS {
                seen.insert(key.clone());
                fields.push(key.clone());
            } else {
                more = true;
            }
        }
    }
    let mut out = Vec::with_capacity(fields.len() + 1);
    if has_id {
        out.push("id".to_string());
    }
    out.extend(fields);
    (out, more)
}

fn columns(records: &[Map<String, Value>], names: &[String]) -> Vec<Column> {
    names
        .iter()
        .map(|name| {
            let mut seen: Option<Kind> = None;
            for record in records {
                let Some(value) = record.get(name).filter(|v| !v.is_null()) else {
                    continue;
                };
                let this = kind(name, value);
                seen = Some(seen.map_or(this, |s| merged(s, this)));
            }
            let (reader, native) = seen.unwrap_or((Reader::Text, "any"));
            Column {
                name: name.clone(),
                reader,
                native: native.to_string(),
            }
        })
        .collect()
}

/// A result's schema, with its rows in batches.
pub type Batches = (Arc<ResultSchema>, Vec<RecordBatch>);

/// The result's schema and its rows as batches of `batch_size`; `None` when it has no rows.
pub fn batches(records: &[Map<String, Value>], batch_size: usize) -> Result<Option<Batches>> {
    if records.is_empty() {
        return Ok(None);
    }
    let (names, more) = names(records);
    let mut columns = columns(records, &names);
    if more {
        columns.push(Column {
            name: REST.to_string(),
            reader: Reader::Json,
            native: "object".to_string(),
        });
    }
    let schema = Arc::new(ResultSchema::new(
        columns
            .iter()
            .map(|c| ColumnMeta {
                name: c.name.clone(),
                logical: c.reader.logical(),
                native_type: c.native.clone(),
                native_id: None,
                origin: None,
            })
            .collect(),
    ));
    let mut out = Vec::new();
    for chunk in records.chunks(batch_size.max(1)) {
        let arrays: Vec<ArrayRef> = columns
            .iter()
            .enumerate()
            .map(|(i, column)| {
                if more && i == columns.len() - 1 {
                    rest(chunk, &names)
                } else {
                    array(column, chunk)
                }
            })
            .collect::<Result<_>>()?;
        out.push(
            RecordBatch::try_new(schema.arrow.clone(), arrays)
                .map_err(|e| DriverError::Other(format!("building a batch: {e}")))?,
        );
    }
    Ok(Some((schema, out)))
}

/// The `…` column: per row, the fields that have no column of their own, as one object.
fn rest(records: &[Map<String, Value>], names: &[String]) -> Result<ArrayRef> {
    let mut b = StringBuilder::new();
    for record in records {
        let left: Map<String, Value> = record
            .iter()
            .filter(|(k, _)| !names.contains(k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if left.is_empty() {
            b.append_null();
        } else {
            b.append_value(Value::Object(left).to_string());
        }
    }
    Ok(Arc::new(b.finish()))
}

/// The cell of `record` in `column`, `None` for a null or a field it does not have.
fn cell<'a>(record: &'a Map<String, Value>, column: &Column) -> Option<&'a Value> {
    record.get(&column.name).filter(|v| !v.is_null())
}

fn array(column: &Column, records: &[Map<String, Value>]) -> Result<ArrayRef> {
    let cell = |record| cell(record, column);
    Ok(match column.reader {
        Reader::Int => {
            let mut b = Int64Builder::new();
            for record in records {
                b.append_option(cell(record).and_then(Value::as_i64));
            }
            Arc::new(b.finish())
        }
        Reader::Float => {
            let mut b = Float64Builder::new();
            for record in records {
                b.append_option(cell(record).and_then(Value::as_f64));
            }
            Arc::new(b.finish())
        }
        Reader::Bool => {
            let mut b = BooleanBuilder::new();
            for record in records {
                b.append_option(cell(record).and_then(Value::as_bool));
            }
            Arc::new(b.finish())
        }
        Reader::Text => {
            let mut b = StringBuilder::new();
            for record in records {
                match cell(record) {
                    None => b.append_null(),
                    Some(Value::String(s)) => b.append_value(s),
                    // A number as the server wrote it.
                    Some(other) => b.append_value(other.to_string()),
                }
            }
            Arc::new(b.finish())
        }
        Reader::Json => {
            let mut b = StringBuilder::new();
            for record in records {
                match cell(record) {
                    None => b.append_null(),
                    Some(value) => b.append_value(value.to_string()),
                }
            }
            Arc::new(b.finish())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Float64Array, Int64Array, StringArray};

    fn ok(results: &str) -> Value {
        outcome(results.as_bytes()).unwrap()
    }

    fn parse(json: &str) -> Vec<Map<String, Value>> {
        rows(serde_json::from_str(json).unwrap()).unwrap()
    }

    #[test]
    fn records_give_their_id_then_their_fields_in_order() {
        let records = parse(
            r#"[{"age":"3.5","born":"2020-01-01T00:00:00Z","id":"person:tobie","n":9223372036854775807,"tags":["a"]},
                {"id":"person:jaime","name":"Jaime","extra":true}]"#,
        );
        let (schema, batches) = batches(&records, 10).unwrap().unwrap();
        let header: Vec<(&str, LogicalType, &str)> = schema
            .columns
            .iter()
            .map(|c| (c.name.as_str(), c.logical, c.native_type.as_str()))
            .collect();
        assert_eq!(
            header,
            [
                ("id", LogicalType::Text, "record"),
                ("age", LogicalType::Text, "string"),
                ("born", LogicalType::Text, "string"),
                ("n", LogicalType::Int, "int"),
                ("tags", LogicalType::Json, "array"),
                ("name", LogicalType::Text, "string"),
                ("extra", LogicalType::Bool, "bool"),
            ]
        );
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        let n = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(n.value(0), i64::MAX);
        assert!(n.is_null(1));
    }

    #[test]
    fn numbers_stay_exact_and_mixed_columns_are_json() {
        let records = parse(
            r#"[{"big":123456789012345678901234567890,"x":1.5,"n":1,"m":1},
                {"big":1,"x":2,"n":2.5,"m":"one"}]"#,
        );
        let (schema, batches) = batches(&records, 10).unwrap().unwrap();
        let logical: Vec<(LogicalType, &str)> = schema
            .columns
            .iter()
            .map(|c| (c.logical, c.native_type.as_str()))
            .collect();
        assert_eq!(
            logical,
            [
                (LogicalType::Json, "any"),
                (LogicalType::Float, "number"),
                (LogicalType::Float, "number"),
                (LogicalType::Json, "any"),
            ]
        );
        let big = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(big.value(0), "123456789012345678901234567890");
        let n = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!((n.value(0), n.value(1)), (1.0, 2.5));
        let m = batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!((m.value(0), m.value(1)), ("1", "\"one\""));
        let alone = parse(r#"[{"big":123456789012345678901234567890}]"#);
        let (schema, _) = super::batches(&alone, 10).unwrap().unwrap();
        assert_eq!(schema.columns[0].native_type, "number");
        assert_eq!(schema.columns[0].logical, LogicalType::Text);
    }

    #[test]
    fn fields_past_the_limit_go_into_the_rest_column() {
        let mut record = Map::new();
        for i in 0..MAX_FIELDS + 2 {
            record.insert(format!("f{i}"), Value::from(i));
        }
        let (schema, batches) = batches(&[record], 10).unwrap().unwrap();
        assert_eq!(schema.columns.len(), MAX_FIELDS + 1);
        assert_eq!(schema.columns[MAX_FIELDS].name, REST);
        let rest = batches[0]
            .column(MAX_FIELDS)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(rest.value(0), r#"{"f256":256,"f257":257}"#);
    }

    #[test]
    fn an_empty_result_has_no_columns_and_batches_respect_their_size() {
        assert!(batches(&parse("[]"), 10).unwrap().is_none());
        let many: Vec<String> = (0..5).map(|i| format!("{{\"n\":{i}}}")).collect();
        let records = parse(&format!("[{}]", many.join(",")));
        let (_, batches) = batches(&records, 2).unwrap().unwrap();
        let sizes: Vec<usize> = batches.iter().map(|b| b.num_rows()).collect();
        assert_eq!(sizes, [2, 2, 1]);
    }

    #[test]
    fn values_that_are_not_lists_are_one_row_and_null_is_none() {
        assert_eq!(parse("[1, \"two\"]")[1][VALUE], Value::from("two"));
        assert_eq!(parse("{\"a\": 1}")[0]["a"], Value::from(1));
        assert_eq!(parse("2")[0][VALUE], Value::from(2));
        assert!(rows(Value::Null).is_none());
    }

    #[test]
    fn the_outcome_is_the_last_result_or_the_error_that_says_why() {
        assert_eq!(
            ok(r#"[{"result":[{"id":"t:1"}],"status":"OK","time":"1ms","type":null}]"#),
            serde_json::json!([{"id": "t:1"}])
        );
        // A transaction: BEGIN's and COMMIT's entries are null.
        assert_eq!(
            ok(
                r#"[{"result":null,"status":"OK"},{"result":[{"a":1}],"status":"OK"},{"result":2,"status":"OK"},{"result":null,"status":"OK"}]"#
            ),
            Value::from(2)
        );
        assert_eq!(ok(r#"[{"result":null,"status":"OK"}]"#), Value::Null);
        let failed = |body: &str| match outcome(body.as_bytes()) {
            Err(DriverError::Database { code, message, .. }) => (code, message),
            other => panic!("{other:?}"),
        };
        assert_eq!(
            failed(
                r#"[{"result":null,"status":"OK"},{"details":{"kind":"NotExecuted"},"kind":"Query","result":"The query was not executed due to a failed transaction","status":"ERR"},{"kind":"Thrown","result":"An error occurred: no","status":"ERR"},{"details":{"kind":"NotExecuted"},"kind":"Query","result":"Cannot COMMIT","status":"ERR"}]"#
            ),
            (Some("Thrown".into()), "An error occurred: no".into())
        );
        assert_eq!(
            failed(
                r#"[{"result":null,"status":"OK"},{"details":{"kind":"Cancelled"},"kind":"Query","result":"The query was not executed due to a cancelled transaction","status":"ERR"},{"result":null,"status":"OK"}]"#
            )
            .1,
            "The query was not executed due to a cancelled transaction"
        );
        assert!(outcome(b"{\"code\": 400}").is_err());
        assert!(outcome(b"not json").is_err());
    }
}
