//! Port of `boot.MysqlRecordPrinter#recordToJson` and the record-filtering part of
//! `DTSConsumer#buildRecordListener` (pure logic, no I/O).

use crate::avro::{Record, Union, Value, OP_DDL};
use crate::convert::convert;
use crate::fastjson::{JObj, JVal};
use anyhow::{bail, Result};

/// Result of `recordToJson` that the listener actually reads.
pub struct Printed {
    pub record_id: Option<i64>,
    pub table: Option<String>,
    pub fields: Option<JObj>,
}

/// `java.lang.String#split(regex)` for a single literal separator: trailing empty strings
/// are removed, and an input without separator yields `[input]`.
pub fn java_split(s: &str, sep: char) -> Vec<&str> {
    if !s.contains(sep) {
        return vec![s];
    }
    let mut v: Vec<&str> = s.split(sep).collect();
    while v.last() == Some(&"") {
        v.pop();
    }
    v
}

/// `common.Util#uncompressionObjectName`
fn uncompression_object_name(name: Option<&str>) -> Option<Vec<String>> {
    let name = name.filter(|n| !n.is_empty())?;
    Some(
        java_split(name, '.')
            .into_iter()
            .map(unescape_name)
            .collect(),
    )
}

fn unescape_name(name: &str) -> String {
    if !name.contains("\\u002E") {
        return name.to_owned();
    }
    let c: Vec<char> = name.chars().collect(); // object names are BMP in practice
    let len = c.len();
    let mut out = String::with_capacity(name.len());
    let mut i = 0;
    while i < len {
        if c[i] == '\\'
            && i + 6 < len
            && c[i + 1] == 'u'
            && c[i + 2] == '0'
            && c[i + 3] == '0'
            && c[i + 4] == '2'
            && c[i + 5] == 'E'
        {
            out.push('.');
            i += 6;
            continue;
        }
        out.push(c[i]);
        i += 1;
    }
    out
}

pub fn record_to_json(record: &Record) -> Result<Printed> {
    if record.operation == OP_DDL {
        return Ok(Printed {
            record_id: None,
            table: None,
            fields: None,
        });
    }
    let fields = match &record.fields {
        Union::Null => None,
        Union::Array(f) => Some(f),
        Union::Str => bail!("java.lang.ClassCastException: java.lang.String cannot be cast to java.util.List (fields)"),
    };
    let image = |u: &'_ Union<Vec<Option<Value<'_>>>>| -> Result<()> {
        if let Union::Str = u {
            bail!("java.lang.ClassCastException: java.lang.String cannot be cast to java.util.List (images)");
        }
        Ok(())
    };
    image(&record.before_images)?;
    image(&record.after_images)?;

    let table = match uncompression_object_name(record.object_name.as_deref()) {
        None => None,
        Some(parts) => match parts.len() {
            2 => Some(parts[1].clone()),
            3 => Some(parts[2].clone()),
            1 => Some(String::new()),
            _ => bail!(
                "invalid db and table name pair for record [id={}]",
                record.id
            ),
        },
    };

    let mut obj = JObj::new();
    if let Some(fields) = fields {
        // FieldEntryHolder: a null image list behaves as an endless stream of nulls.
        let mut before = images_iter(&record.before_images);
        let mut after = images_iter(&record.after_images);
        for field in fields {
            let (Some(b), Some(a)) = (before.next(), after.next()) else {
                break;
            };
            let mut col = JObj::new();
            col.put("BF", conv(field.data_type_number, b)?);
            col.put("AF", conv(field.data_type_number, a)?);
            obj.put(&field.name, JVal::Obj(col));
        }
    }
    Ok(Printed {
        record_id: Some(record.id),
        table,
        fields: Some(obj),
    })
}

fn images_iter<'r, 'a>(
    u: &'r Union<Vec<Option<Value<'a>>>>,
) -> Box<dyn Iterator<Item = Option<&'r Value<'a>>> + 'r> {
    match u {
        Union::Array(v) => Box::new(v.iter().map(|x| x.as_ref())),
        _ => Box::new(std::iter::repeat(None)),
    }
}

fn conv(t: i32, v: Option<&Value>) -> Result<JVal> {
    Ok(match v {
        None => JVal::Null,
        Some(v) => JVal::Str(convert(t, v)?),
    })
}

/// Settings read from the config file that drive filtering.
pub struct Filter {
    pub focus_tables: Option<String>,
    pub focus_bus_ids: String,
}

/// What the listener does with one record.
pub struct Outcome {
    /// `(table, payload)` to send, if any.
    pub send: Option<(String, String)>,
    /// `recordID` used for the save point (`-1` when absent).
    pub record_id: i64,
    /// for debug logging: table name, column values (`{col: {BF, AF}}`) and why the record
    /// was not sent (`None` when it is sent)
    pub table: Option<String>,
    pub fields: Option<JObj>,
    pub skipped: Option<&'static str>,
}

pub fn process(record: &Record, filter: &Filter) -> Result<Outcome> {
    let printed = record_to_json(record)?;
    let record_id = printed.record_id.unwrap_or(-1);
    let mut send = None;
    let mut fields = printed.fields;
    let skipped = if let Some(table) = printed.table.as_deref() {
        let Some(focus) = filter.focus_tables.as_deref() else {
            bail!("java.lang.NullPointerException: focus_tables is not configured");
        };
        if java_split(focus, ',').contains(&table) {
            let fields = fields.get_or_insert_with(JObj::new);
            let keep =
                filter.focus_bus_ids.is_empty() || bus_id_matches(fields, &filter.focus_bus_ids);
            if keep {
                let mut info = JObj::new();
                info.put("record_ID", JVal::Long(record_id));
                info.put("recordTimestamp", JVal::Long(record.source_timestamp));
                info.put("table", JVal::Str(table.to_owned()));
                info.put("fields", JVal::Str(fields.to_json_string()));
                info.put("optType", JVal::Str(record.operation_name().to_owned()));
                send = Some((table.to_owned(), info.to_json_string()));
                None
            } else {
                Some("bus_id not in focus_bus_ids")
            }
        } else {
            Some("table not in focus_tables")
        }
    } else {
        Some("not a row change (BEGIN/COMMIT/DDL/HEARTBEAT ...)")
    };
    Ok(Outcome {
        send,
        record_id,
        table: printed.table,
        fields,
        skipped,
    })
}

/// `DTSConsumer#filter_bus_id`: keep only when `fields.bus_id.AF` is in the list.
fn bus_id_matches(fields: &JObj, focus_bus_ids: &str) -> bool {
    let Some(JVal::Obj(col)) = fields.get("bus_id") else {
        return false;
    };
    let af = match col.get("AF") {
        Some(JVal::Str(s)) => s.as_str(),
        _ => "null", // String.valueOf(null)
    };
    java_split(focus_bus_ids, ',').contains(&af)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::avro::{decode, enc, Field};

    #[test]
    fn split_semantics() {
        assert_eq!(java_split("a,b,", ','), vec!["a", "b"]);
        assert_eq!(java_split("a,,b", ','), vec!["a", "", "b"]);
        assert_eq!(java_split("", ','), vec![""]);
        assert_eq!(java_split(",", ','), Vec::<&str>::new());
        assert_eq!(java_split("db.t", '.'), vec!["db", "t"]);
    }

    #[test]
    fn unescape() {
        assert_eq!(unescape_name("a\\u002Eb"), "a.b");
        assert_eq!(unescape_name("a\\u002E"), "a\\u002E"); // Java's `i < length-6` quirk
    }

    fn sample(op: usize, bus_id: &str) -> Vec<u8> {
        let rec = Record {
            id: 7,
            source_timestamp: 1748241090,
            operation: op,
            object_name: Some("gym.rb_user_setting".into()),
            fields: Union::Array(vec![
                Field {
                    name: "id".into(),
                    data_type_number: 3,
                },
                Field {
                    name: "bus_id".into(),
                    data_type_number: 3,
                },
                Field {
                    name: "name".into(),
                    data_type_number: 253,
                },
            ]),
            before_images: Union::Null,
            after_images: Union::Array(vec![
                Some(Value::Integer { value: "1".into() }),
                Some(Value::Integer {
                    value: bus_id.to_owned().into(),
                }),
                None,
            ]),
        };
        enc::encode(&rec)
    }

    #[test]
    fn insert_record_end_to_end() {
        let bytes = sample(0, "9");
        let rec = decode(&bytes).unwrap();
        let f = Filter {
            focus_tables: Some("rb_user_setting,x".into()),
            focus_bus_ids: String::new(),
        };
        let out = process(&rec, &f).unwrap();
        let (table, payload) = out.send.unwrap();
        assert_eq!(table, "rb_user_setting");
        assert_eq!(
            payload,
            r#"{"optType":"INSERT","record_ID":7,"fields":"{\"name\":{},\"id\":{\"AF\":\"1\"},\"bus_id\":{\"AF\":\"9\"}}","recordTimestamp":1748241090,"table":"rb_user_setting"}"#
        );

        let f = Filter {
            focus_tables: Some("rb_user_setting".into()),
            focus_bus_ids: "1,2".into(),
        };
        assert!(process(&rec, &f).unwrap().send.is_none());
        let f = Filter {
            focus_tables: Some("rb_user_setting".into()),
            focus_bus_ids: "1,9".into(),
        };
        assert!(process(&rec, &f).unwrap().send.is_some());
        let f = Filter {
            focus_tables: Some("other".into()),
            focus_bus_ids: String::new(),
        };
        assert!(process(&rec, &f).unwrap().send.is_none());
    }

    #[test]
    fn ddl_is_skipped_with_minus_one_id() {
        let bytes = sample(OP_DDL, "1");
        let rec = decode(&bytes).unwrap();
        let f = Filter {
            focus_tables: None,
            focus_bus_ids: String::new(),
        };
        let out = process(&rec, &f).unwrap();
        assert!(out.send.is_none());
        assert_eq!(out.record_id, -1);
    }
}
