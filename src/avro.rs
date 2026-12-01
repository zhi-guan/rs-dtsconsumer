//! Zero-copy decoder for the Aliyun DTS `com.alibaba.dts.formats.avro.Record` schema
//! (see `schema/Record.avsc`). Strings borrow from the Kafka payload whenever they are
//! valid UTF-8 (invalid sequences are replaced exactly like Avro-Java's `new String(bytes, UTF_8)`).

use anyhow::{bail, Context, Result};
use std::borrow::Cow;

pub const OPERATIONS: [&str; 17] = [
    "INSERT",
    "UPDATE",
    "DELETE",
    "DDL",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "ABORT",
    "HEARTBEAT",
    "CHECKPOINT",
    "COMMAND",
    "FILL",
    "FINISH",
    "CONTROL",
    "RDB",
    "NOOP",
    "INIT",
];
pub const OP_DDL: usize = 3;
const SOURCE_TYPES: usize = 13;
const EMPTY_OBJECT_SYMBOLS: usize = 2;

#[derive(Debug, Clone, PartialEq)]
pub struct Record<'a> {
    pub id: i64,
    pub source_timestamp: i64,
    pub operation: usize,
    pub object_name: Option<Cow<'a, str>>,
    pub fields: Union<Vec<Field<'a>>>,
    pub before_images: Union<Vec<Option<Value<'a>>>>,
    pub after_images: Union<Vec<Option<Value<'a>>>>,
}

impl Record<'_> {
    pub fn operation_name(&self) -> &'static str {
        OPERATIONS[self.operation]
    }
}

/// `[null, string, array<..>]` unions used by fields / beforeImages / afterImages.
#[derive(Debug, Clone, PartialEq)]
pub enum Union<T> {
    Null,
    Str,
    Array(T),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Field<'a> {
    pub name: Cow<'a, str>,
    pub data_type_number: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct DateTime {
    pub year: Option<i32>,
    pub month: Option<i32>,
    pub day: Option<i32>,
    pub hour: Option<i32>,
    pub minute: Option<i32>,
    pub second: Option<i32>,
    pub millis: Option<i32>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value<'a> {
    Integer {
        value: Cow<'a, str>,
    },
    Character {
        charset: Cow<'a, str>,
        value: &'a [u8],
    },
    Decimal {
        value: Cow<'a, str>,
    },
    Float {
        value: f64,
    },
    Timestamp {
        timestamp: i64,
        millis: i32,
    },
    DateTime(DateTime),
    TimestampWithTimeZone(DateTime),
    BinaryGeometry(&'a [u8]),
    TextGeometry(Cow<'a, str>),
    BinaryObject(&'a [u8]),
    TextObject(Cow<'a, str>),
    EmptyObject,
}

impl Value<'_> {
    pub fn java_class(&self) -> &'static str {
        match self {
            Value::Integer { .. } => "Integer",
            Value::Character { .. } => "Character",
            Value::Decimal { .. } => "Decimal",
            Value::Float { .. } => "Float",
            Value::Timestamp { .. } => "Timestamp",
            Value::DateTime(_) => "DateTime",
            Value::TimestampWithTimeZone(_) => "TimestampWithTimeZone",
            Value::BinaryGeometry(_) => "BinaryGeometry",
            Value::TextGeometry(_) => "TextGeometry",
            Value::BinaryObject(_) => "BinaryObject",
            Value::TextObject(_) => "TextObject",
            Value::EmptyObject => "EmptyObject",
        }
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn long(&mut self) -> Result<i64> {
        let mut n: u64 = 0;
        let mut shift = 0;
        loop {
            let b = *self
                .buf
                .get(self.pos)
                .context("avro: unexpected end of data")?;
            self.pos += 1;
            n |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                bail!("avro: invalid long encoding");
            }
        }
        Ok(((n >> 1) as i64) ^ -((n & 1) as i64))
    }

    fn int(&mut self) -> Result<i32> {
        let v = self.long()?;
        i32::try_from(v).map_err(|_| anyhow::anyhow!("avro: invalid int encoding"))
    }

    fn len(&mut self) -> Result<usize> {
        let l = self.long()?;
        if l < 0 {
            bail!("avro: Malformed data. Length is negative: {l}");
        }
        Ok(l as usize)
    }

    fn bytes(&mut self) -> Result<&'a [u8]> {
        let l = self.len()?;
        let end = self.pos.checked_add(l).context("avro: length overflow")?;
        let s = self
            .buf
            .get(self.pos..end)
            .context("avro: unexpected end of data")?;
        self.pos = end;
        Ok(s)
    }

    fn string(&mut self) -> Result<Cow<'a, str>> {
        Ok(crate::charset::utf8(self.bytes()?))
    }

    fn skip_string(&mut self) -> Result<()> {
        self.bytes().map(|_| ())
    }

    fn double(&mut self) -> Result<f64> {
        let s = self
            .buf
            .get(self.pos..self.pos + 8)
            .context("avro: unexpected end of data")?;
        self.pos += 8;
        Ok(f64::from_le_bytes(s.try_into().unwrap()))
    }

    fn enum_idx(&mut self, n: usize) -> Result<usize> {
        let i = self.int()?;
        if i < 0 || i as usize >= n {
            bail!("avro: enum index {i} out of range");
        }
        Ok(i as usize)
    }

    fn union_idx(&mut self, n: usize) -> Result<usize> {
        let i = self.long()?;
        if i < 0 || i as usize >= n {
            bail!("avro: union index {i} out of range");
        }
        Ok(i as usize)
    }

    /// Iterate avro array/map blocks, calling `f` once per item.
    fn blocks(&mut self, mut f: impl FnMut(&mut Self) -> Result<()>) -> Result<()> {
        loop {
            let mut count = self.long()?;
            if count == 0 {
                return Ok(());
            }
            if count < 0 {
                count = count.checked_neg().context("avro: bad block count")?;
                self.long()?; // block size in bytes
            }
            for _ in 0..count {
                f(self)?;
            }
        }
    }

    fn opt_int(&mut self) -> Result<Option<i32>> {
        Ok(match self.union_idx(2)? {
            0 => None,
            _ => Some(self.int()?),
        })
    }

    fn datetime(&mut self) -> Result<DateTime> {
        Ok(DateTime {
            year: self.opt_int()?,
            month: self.opt_int()?,
            day: self.opt_int()?,
            hour: self.opt_int()?,
            minute: self.opt_int()?,
            second: self.opt_int()?,
            millis: self.opt_int()?,
        })
    }

    fn value(&mut self) -> Result<Option<Value<'a>>> {
        Ok(Some(match self.union_idx(13)? {
            0 => return Ok(None),
            1 => {
                self.int()?; // precision
                Value::Integer {
                    value: self.string()?,
                }
            }
            2 => Value::Character {
                charset: self.string()?,
                value: self.bytes()?,
            },
            3 => {
                let value = self.string()?;
                self.int()?;
                self.int()?;
                Value::Decimal { value }
            }
            4 => {
                let value = self.double()?;
                self.int()?;
                self.int()?;
                Value::Float { value }
            }
            5 => Value::Timestamp {
                timestamp: self.long()?,
                millis: self.int()?,
            },
            6 => Value::DateTime(self.datetime()?),
            7 => {
                let dt = self.datetime()?;
                self.skip_string()?;
                Value::TimestampWithTimeZone(dt)
            }
            8 => {
                self.skip_string()?;
                Value::BinaryGeometry(self.bytes()?)
            }
            9 => {
                self.skip_string()?;
                Value::TextGeometry(self.string()?)
            }
            10 => {
                self.skip_string()?;
                Value::BinaryObject(self.bytes()?)
            }
            11 => {
                self.skip_string()?;
                Value::TextObject(self.string()?)
            }
            _ => {
                self.enum_idx(EMPTY_OBJECT_SYMBOLS)?;
                Value::EmptyObject
            }
        }))
    }

    fn images(&mut self) -> Result<Union<Vec<Option<Value<'a>>>>> {
        Ok(match self.union_idx(3)? {
            0 => Union::Null,
            1 => {
                self.skip_string()?;
                Union::Str
            }
            _ => {
                let mut v = Vec::new();
                self.blocks(|r| {
                    v.push(r.value()?);
                    Ok(())
                })?;
                Union::Array(v)
            }
        })
    }
}

pub fn decode(buf: &[u8]) -> Result<Record<'_>> {
    let mut r = Reader { buf, pos: 0 };
    r.int()?; // version
    let id = r.long()?;
    let source_timestamp = r.long()?;
    r.skip_string()?; // sourcePosition
    r.skip_string()?; // safeSourcePosition
    r.skip_string()?; // sourceTxid
    r.enum_idx(SOURCE_TYPES)?; // source.sourceType
    r.skip_string()?; // source.version
    let operation = r.enum_idx(OPERATIONS.len())?;
    let object_name = match r.union_idx(2)? {
        0 => None,
        _ => Some(r.string()?),
    };
    if r.union_idx(2)? == 1 {
        r.blocks(|r| r.long().map(|_| ()))?; // processTimestamps
    }
    r.blocks(|r| {
        r.skip_string()?;
        r.skip_string()
    })?; // tags
    let fields = match r.union_idx(3)? {
        0 => Union::Null,
        1 => {
            r.skip_string()?;
            Union::Str
        }
        _ => {
            let mut v = Vec::new();
            r.blocks(|r| {
                let name = r.string()?;
                let data_type_number = r.int()?;
                v.push(Field {
                    name,
                    data_type_number,
                });
                Ok(())
            })?;
            Union::Array(v)
        }
    };
    let before_images = r.images()?;
    let after_images = r.images()?;
    r.long()?; // bornTimestamp
    Ok(Record {
        id,
        source_timestamp,
        operation,
        object_name,
        fields,
        before_images,
        after_images,
    })
}

/// Minimal encoder, used by tests and the Java cross-check fixture generator.
#[cfg(test)]
pub mod enc {
    use super::*;

    #[derive(Default)]
    pub struct W(pub Vec<u8>);
    impl W {
        pub fn long(&mut self, v: i64) -> &mut Self {
            let mut n = ((v << 1) ^ (v >> 63)) as u64;
            loop {
                let b = (n & 0x7f) as u8;
                n >>= 7;
                if n == 0 {
                    self.0.push(b);
                    break;
                }
                self.0.push(b | 0x80);
            }
            self
        }
        pub fn bytes(&mut self, b: &[u8]) -> &mut Self {
            self.long(b.len() as i64);
            self.0.extend_from_slice(b);
            self
        }
        pub fn str(&mut self, s: &str) -> &mut Self {
            self.bytes(s.as_bytes())
        }
        pub fn double(&mut self, d: f64) -> &mut Self {
            self.0.extend_from_slice(&d.to_le_bytes());
            self
        }
        pub fn opt_int(&mut self, v: Option<i32>) -> &mut Self {
            match v {
                None => self.long(0),
                Some(i) => self.long(1).long(i as i64),
            }
        }
        pub fn datetime(&mut self, d: &DateTime) -> &mut Self {
            for v in [d.year, d.month, d.day, d.hour, d.minute, d.second, d.millis] {
                self.opt_int(v);
            }
            self
        }
        pub fn value(&mut self, v: &Option<Value>) -> &mut Self {
            match v {
                None => self.long(0),
                Some(Value::Integer { value }) => self.long(1).long(0).str(value),
                Some(Value::Character { charset, value }) => self.long(2).str(charset).bytes(value),
                Some(Value::Decimal { value }) => self.long(3).str(value).long(0).long(0),
                Some(Value::Float { value }) => self.long(4).double(*value).long(0).long(0),
                Some(Value::Timestamp { timestamp, millis }) => {
                    self.long(5).long(*timestamp).long(*millis as i64)
                }
                Some(Value::DateTime(d)) => self.long(6).datetime(d),
                Some(Value::TimestampWithTimeZone(d)) => self.long(7).datetime(d).str("+08:00"),
                Some(Value::BinaryGeometry(b)) => self.long(8).str("POINT").bytes(b),
                Some(Value::TextGeometry(s)) => self.long(9).str("POINT").str(s),
                Some(Value::BinaryObject(b)) => self.long(10).str("BLOB").bytes(b),
                Some(Value::TextObject(s)) => self.long(11).str("TEXT").str(s),
                Some(Value::EmptyObject) => self.long(12).long(0),
            }
        }
        pub fn images(&mut self, im: &Union<Vec<Option<Value>>>) -> &mut Self {
            match im {
                Union::Null => self.long(0),
                Union::Str => self.long(1).str("ddl"),
                Union::Array(v) => {
                    self.long(2);
                    if !v.is_empty() {
                        self.long(v.len() as i64);
                        for x in v {
                            self.value(x);
                        }
                    }
                    self.long(0)
                }
            }
        }
    }

    pub fn encode(r: &Record) -> Vec<u8> {
        let mut w = W::default();
        w.long(1).long(r.id).long(r.source_timestamp);
        w.str("mysql-bin.000001:4@1@1@1").str("").str("123");
        w.long(0).str("5.7"); // Source
        w.long(r.operation as i64);
        match &r.object_name {
            None => w.long(0),
            Some(s) => w.long(1).str(s),
        };
        w.long(1).long(-2).long(4).long(1).long(2).long(0); // processTimestamps, negative block
        w.long(1).str("thread_id").str("42").long(0); // tags
        match &r.fields {
            Union::Null => w.long(0),
            Union::Str => w.long(1).str("CREATE TABLE x"),
            Union::Array(v) => {
                w.long(2);
                if !v.is_empty() {
                    w.long(v.len() as i64);
                    for f in v {
                        w.str(&f.name).long(f.data_type_number as i64);
                    }
                }
                w.long(0)
            }
        };
        w.images(&r.before_images).images(&r.after_images);
        w.long(r.source_timestamp * 1000);
        w.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let rec = Record {
            id: 214401038,
            source_timestamp: 1748241090,
            operation: 1,
            object_name: Some("db.rb_user_setting".into()),
            fields: Union::Array(vec![
                Field {
                    name: "id".into(),
                    data_type_number: 3,
                },
                Field {
                    name: "name".into(),
                    data_type_number: 253,
                },
            ]),
            before_images: Union::Array(vec![Some(Value::Integer { value: "1".into() }), None]),
            after_images: Union::Array(vec![
                Some(Value::Integer { value: "1".into() }),
                Some(Value::Character {
                    charset: "utf8mb4".into(),
                    value: "张三".as_bytes(),
                }),
            ]),
        };
        let bytes = enc::encode(&rec);
        assert_eq!(decode(&bytes).unwrap(), rec);
        assert!(decode(&bytes[..bytes.len() - 3]).is_err());
    }
}
