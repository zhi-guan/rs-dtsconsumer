//! Port of `recordprocessor.mysql.MysqlFieldConverter` + `FieldValue#toString()`.
//!
//! Every function returns exactly the string Java would have produced, or an error in
//! every case where Java would have thrown (ClassCastException, NPE, unsupported charset…).

use crate::avro::{DateTime, Value};
use crate::{charset, jdouble};
use anyhow::{anyhow, bail, Result};
use std::sync::atomic::{AtomicU64, Ordering};

/// `FIELD_CONVERTER.convert(field, value).toString()`
pub fn convert(data_type_number: i32, v: &Value) -> Result<String> {
    let cce = || {
        anyhow!(
            "java.lang.ClassCastException: {} cannot be cast for dataTypeNumber {data_type_number}",
            v.java_class()
        )
    };
    match data_type_number {
        // DecimalStringAdapter
        0 | 246 => match v {
            Value::Decimal { value } => Ok(ascii_roundtrip(value)),
            _ => Err(cce()),
        },
        // NumberStringAdapter
        1 | 2 | 3 | 8 | 9 | 16 => match v {
            Value::Integer { value } => Ok(ascii_roundtrip(value)),
            _ => Err(cce()),
        },
        // DoubleStringAdapter
        4 | 5 => match v {
            Value::Float { value } => Ok(jdouble::to_string(*value)),
            _ => Err(cce()),
        },
        // UTF8StringEncodeAdapter casts to java.lang.String, which never matches an image value
        6 => Err(cce()),
        7 => match v {
            Value::Timestamp { timestamp, millis } => timestamp_string(*timestamp, *millis),
            _ => Err(cce()),
        },
        10 => match v {
            Value::DateTime(d) => {
                let mut b = vec![0u8; 10];
                encode_date(d, &mut b, 0)?;
                Ok(decode_ascii(&b))
            }
            _ => Err(cce()),
        },
        11 => match v {
            Value::DateTime(d) => time_string(*d),
            _ => Err(cce()),
        },
        12 | 14 => match v {
            Value::DateTime(d) => {
                let has_millis = matches!(d.millis, Some(m) if m != 0);
                let mut b = vec![0u8; if has_millis { 26 } else { 19 }];
                encode_date(d, &mut b, 0)?;
                b[10] = b' ';
                encode_time(d, &mut b, 11)?;
                encode_time_millis(d, &mut b, 19)?;
                Ok(decode_ascii(&b))
            }
            _ => Err(cce()),
        },
        13 => match v {
            Value::DateTime(d) => Ok(req(d.year, "year")?.to_string()),
            _ => Err(cce()),
        },
        15 | 253 | 254 => match v {
            Value::Character { charset, value } => charset::decode(charset, value),
            _ => Err(cce()),
        },
        255 => match v {
            Value::BinaryGeometry(_) => Ok(object_to_string()),
            _ => Err(cce()),
        },
        249..=252 => match v {
            Value::BinaryObject(_) => Ok(object_to_string()),
            _ => Err(cce()),
        },
        245 | 247 | 248 => match v {
            Value::TextObject(s) => Ok(s.to_string()), // getBytes(UTF_8) + decode = identity
            _ => Err(cce()),
        },
        0..=255 => bail!(
            "java.lang.NullPointerException: no adapter for dataTypeNumber {data_type_number}"
        ),
        _ => bail!("java.lang.ArrayIndexOutOfBoundsException: {data_type_number}"),
    }
}

fn req(v: Option<i32>, name: &str) -> Result<i32> {
    v.ok_or_else(|| anyhow!("java.lang.NullPointerException: DateTime.{name} is null"))
}

/// `s.getBytes(US_ASCII)` then `new String(bytes, "ASCII")`.
fn ascii_roundtrip(s: &str) -> String {
    if s.is_ascii() {
        return s.to_owned();
    }
    s.chars()
        .map(|c| if c.is_ascii() { c } else { '?' })
        .collect()
}

fn decode_ascii(b: &[u8]) -> String {
    b.iter()
        .map(|&x| if x < 0x80 { x as char } else { '\u{FFFD}' })
        .collect()
}

/// `Object#toString()` of a FieldValue without encoding (BLOB / GEOMETRY columns):
/// `recordprocessor.FieldValue@<identityHashCode>`. The hash is not reproducible, so a
/// pseudo-random 31-bit value of the same shape is generated.
fn object_to_string() -> String {
    static STATE: AtomicU64 = AtomicU64::new(0);
    let mut x = STATE.load(Ordering::Relaxed);
    if x == 0 {
        x = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9E37_79B9_7F4A_7C15)
            | 1;
    }
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    STATE.store(x, Ordering::Relaxed);
    let h = ((x >> 33) as u32 & 0x7fff_ffff).max(1);
    format!("recordprocessor.FieldValue@{h:x}")
}

fn timestamp_string(ts: i64, millis: i32) -> Result<String> {
    const PREFIX: [&str; 7] = ["", "0", "00", "000", "0000", "00000", "000000"];
    let m = millis.to_string();
    let pad = 6i64 - m.len() as i64;
    if !(0..=6).contains(&pad) {
        bail!("java.lang.ArrayIndexOutOfBoundsException: {pad}");
    }
    Ok(format!("{ts}.{}{m}", PREFIX[pad as usize]))
}

fn digit(x: i32) -> u8 {
    ('0' as i32).wrapping_add(x) as u8
}

fn put(out: &mut [u8], i: usize, b: u8) -> Result<()> {
    *out.get_mut(i)
        .ok_or_else(|| anyhow!("java.lang.ArrayIndexOutOfBoundsException: {i}"))? = b;
    Ok(())
}

fn encode_date(d: &DateTime, out: &mut [u8], p: usize) -> Result<()> {
    let year = req(d.year, "year")?;
    put(out, p, digit(year / 1000))?;
    put(out, p + 1, digit(year % 1000 / 100))?;
    put(out, p + 2, digit(year % 100 / 10))?;
    put(out, p + 3, digit(year % 10))?;
    put(out, p + 4, b'-')?;
    let month = req(d.month, "month")?;
    put(out, p + 5, digit(month / 10))?;
    put(out, p + 6, digit(month % 10))?;
    put(out, p + 7, b'-')?;
    let day = req(d.day, "day")?;
    put(out, p + 8, digit(day / 10))?;
    put(out, p + 9, digit(day % 10))
}

fn encode_time(d: &DateTime, out: &mut [u8], p: usize) -> Result<()> {
    let hour = req(d.hour, "hour")?;
    put(out, p, digit(hour / 10))?;
    put(out, p + 1, digit(hour % 10))?;
    put(out, p + 2, b':')?;
    let minute = req(d.minute, "minute")?;
    put(out, p + 3, digit(minute / 10))?;
    put(out, p + 4, digit(minute % 10))?;
    put(out, p + 5, b':')?;
    let second = req(d.second, "second")?;
    put(out, p + 6, digit(second / 10))?;
    put(out, p + 7, digit(second % 10))
}

fn encode_time_millis(d: &DateTime, out: &mut [u8], p: usize) -> Result<()> {
    if let Some(mut m) = d.millis.filter(|&m| m != 0) {
        put(out, p, b'.')?;
        put(out, p + 1, digit(m / 100000))?;
        m %= 100000;
        put(out, p + 2, digit(m / 10000))?;
        m %= 10000;
        put(out, p + 3, digit(m / 1000))?;
        m %= 1000;
        put(out, p + 4, digit(m / 100))?;
        m %= 100;
        put(out, p + 5, digit(m / 10))?;
        put(out, p + 6, digit(m % 10))?;
    }
    Ok(())
}

/// `TimeAdapter` (MySQL TIME, may be negative or exceed 24h).
fn time_string(mut d: DateTime) -> Result<String> {
    let hour = req(d.hour, "hour")?;
    let head = if hour <= -100 {
        2
    } else if !(0..100).contains(&hour)
        || req(d.minute, "minute")? < 0
        || req(d.second, "second")? < 0
        || matches!(d.millis, Some(m) if m < 0)
    {
        1
    } else {
        0
    };
    let has_millis = matches!(d.millis, Some(m) if m != 0);
    let mut b = vec![0u8; if has_millis { 15 + head } else { 8 + head }];
    let mut index = 0;
    if head > 0 && hour <= 0 {
        d.hour = Some(hour.wrapping_neg());
        d.minute = Some(req(d.minute, "minute")?.wrapping_neg());
        d.second = Some(req(d.second, "second")?.wrapping_neg());
        d.millis = d.millis.map(i32::wrapping_neg);
        put(&mut b, index, b'-')?;
        index += 1;
    }
    let h = req(d.hour, "hour")?;
    if h >= 100 {
        put(&mut b, index, digit(h / 100))?;
        index += 1;
        d.hour = Some(h % 100);
    }
    encode_time(&d, &mut b, index)?;
    encode_time_millis(&d, &mut b, index + 8)?;
    Ok(decode_ascii(&b))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dt(y: i32, mo: i32, d: i32, h: i32, mi: i32, s: i32, ms: Option<i32>) -> DateTime {
        DateTime {
            year: Some(y),
            month: Some(mo),
            day: Some(d),
            hour: Some(h),
            minute: Some(mi),
            second: Some(s),
            millis: ms,
        }
    }

    #[test]
    fn doubles_like_java() {
        let java_double_to_string = jdouble::to_string;
        for (d, s) in [
            (1.0, "1.0"),
            (0.1, "0.1"),
            (-2.5, "-2.5"),
            (100.0, "100.0"),
            (1234567.0, "1234567.0"),
            (12345678.0, "1.2345678E7"),
            (1e7, "1.0E7"),
            (0.001, "0.001"),
            (0.0001, "1.0E-4"),
            (1.100000023841858, "1.100000023841858"),
            (123.456, "123.456"),
            (1e21, "1.0E21"),
            (1e23, "9.999999999999999E22"),
            (-0.0, "-0.0"),
            (f64::NAN, "NaN"),
        ] {
            assert_eq!(java_double_to_string(d), s, "{d}");
        }
    }

    #[test]
    fn datetimes() {
        let v = Value::DateTime(dt(2024, 1, 2, 3, 4, 5, None));
        assert_eq!(convert(12, &v).unwrap(), "2024-01-02 03:04:05");
        assert_eq!(convert(10, &v).unwrap(), "2024-01-02");
        assert_eq!(convert(13, &v).unwrap(), "2024");
        assert_eq!(convert(11, &v).unwrap(), "03:04:05");
        let v = Value::DateTime(dt(2024, 1, 2, 3, 4, 5, Some(120)));
        assert_eq!(convert(12, &v).unwrap(), "2024-01-02 03:04:05.000120");
        let v = Value::DateTime(dt(0, 0, 0, -838, -59, -59, None));
        assert_eq!(convert(11, &v).unwrap(), "-838:59:59");
        let v = Value::DateTime(dt(0, 0, 0, 120, 1, 2, Some(5)));
        assert_eq!(convert(11, &v).unwrap(), "120:01:02.000005");
        let v = Value::DateTime(dt(0, 0, 0, -1, -2, -3, None));
        assert_eq!(convert(11, &v).unwrap(), "-01:02:03");
        assert!(convert(12, &Value::DateTime(DateTime::default())).is_err());
    }

    #[test]
    fn timestamps() {
        let v = Value::Timestamp {
            timestamp: 1700000000,
            millis: 0,
        };
        assert_eq!(convert(7, &v).unwrap(), "1700000000.000000");
        let v = Value::Timestamp {
            timestamp: 1700000000,
            millis: 123,
        };
        assert_eq!(convert(7, &v).unwrap(), "1700000000.000123");
        assert!(convert(
            7,
            &Value::Timestamp {
                timestamp: 1,
                millis: 1234567
            }
        )
        .is_err());
    }

    #[test]
    fn strings_and_charsets() {
        let s = "张三".as_bytes();
        let c = |cs: &'static str, v: &'static [u8]| Value::Character {
            charset: cs.into(),
            value: v,
        };
        assert_eq!(convert(253, &c("utf8mb4", s)).unwrap(), "张三");
        assert_eq!(convert(253, &c("utf8", s)).unwrap(), "张三");
        assert_eq!(convert(253, &c("gbk", &[0xD5, 0xC5])).unwrap(), "张");
        assert_eq!(
            convert(253, &c("latin1", &[0x80, 0xE9])).unwrap(),
            "\u{80}é"
        ); // Java: latin1 = ISO-8859-1
        assert_eq!(convert(253, &c("binary", &[0x80])).unwrap(), "\u{80}");
        assert_eq!(
            convert(253, &c("ascii", &[0x41, 0x80])).unwrap(),
            "A\u{FFFD}"
        );
        assert!(convert(253, &c("utf8mb3", s)).is_err());
        assert_eq!(
            convert(
                3,
                &Value::Integer {
                    value: "-42".into()
                }
            )
            .unwrap(),
            "-42"
        );
        assert_eq!(
            convert(
                246,
                &Value::Decimal {
                    value: "3.14".into()
                }
            )
            .unwrap(),
            "3.14"
        );
        assert_eq!(
            convert(245, &Value::TextObject("{\"a\":1}".into())).unwrap(),
            "{\"a\":1}"
        );
        assert!(convert(252, &Value::BinaryObject(b"x"))
            .unwrap()
            .starts_with("recordprocessor.FieldValue@"));
        assert!(convert(3, &Value::TextObject("x".into())).is_err());
        assert!(convert(6, &Value::TextObject("x".into())).is_err());
        assert!(convert(100, &Value::TextObject("x".into())).is_err());
    }
}
