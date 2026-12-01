//! Cross-check against the original Java implementation.
//!
//! `cargo test xcheck_generate -- --ignored` writes random DTS Avro records to
//! `xcheck/fixtures/*.avro` and the Rust results to `xcheck/rust_out.txt`.
//! `xcheck/run.sh` then runs `xcheck/XCheck.java` against the original jar and diffs.

use crate::avro::{self, enc, DateTime, Field, Record, Union, Value};
use crate::record::{process, Filter};
use std::fmt::Write as _;

pub const FOCUS_TABLES: &str = "rb_user,rb_order,,t3,rb_\"q\",表";
pub const FOCUS_BUS_IDS: [&str; 2] = ["", "1,2,3,null,10086"];

struct Rng(u64, bool);
impl Rng {
    /// error-injecting coin flip; never fires for "clean" records
    fn bug(&mut self, pct: u64) -> bool {
        self.1 && self.chance(pct)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
    fn pick<'a, T>(&mut self, v: &'a [T]) -> &'a T {
        &v[self.below(v.len() as u64) as usize]
    }
    fn i32_in(&mut self, lo: i32, hi: i32) -> i32 {
        lo + self.below((hi - lo + 1) as u64) as i32
    }
}

const NAME_PARTS: [&str; 16] = [
    "id",
    "bus_id",
    "user_id",
    "name",
    "edit_time",
    "create_time",
    "Aa",
    "BB",
    "状态",
    "a\"b",
    "x\\y",
    "c\u{1}",
    "tab\t",
    "e\u{2028}",
    "emoji😀",
    "z",
];
const CHARSETS: [&str; 16] = [
    "utf8mb4", "utf8", "UTF8", "gbk", "gb2312", "latin1", "binary", "ascii", "big5", "utf16",
    "ucs2", "utf16le", "cp1251", "latin2", "sjis", "euckr",
];
const ODD_CHARSETS: [&str; 4] = ["utf8mb3", "", "koi8r", "utf32"];

fn rand_string(r: &mut Rng) -> String {
    let pool: [&str; 14] = [
        "a", "Z", "0", " ", "\"", "\\", "/", "\n", "\u{0}", "\u{7f}", "\u{85}", "中文", "\u{2029}",
        "😀",
    ];
    let n = r.below(8);
    (0..n).map(|_| *r.pick(&pool)).collect()
}

fn rand_bytes(r: &mut Rng) -> Vec<u8> {
    let n = r.below(10);
    let mut v: Vec<u8> = (0..n).map(|_| r.next() as u8).collect();
    if r.chance(50) {
        v = "张三abc".as_bytes().to_vec();
    }
    v
}

fn rand_double(r: &mut Rng) -> f64 {
    let base = [
        0.0,
        -0.0,
        1.0,
        0.1,
        0.001,
        0.0001,
        1e7,
        9999999.0,
        12345678.9,
        1.100000023841858,
        3.4028234663852886e38,
        1e-10,
        123.456,
        -2.5e-3,
        1e21,
        1e22,
        1e23,
        2e-3,
        5e-324,
        f64::MAX,
    ];
    if r.chance(50) {
        *r.pick(&base)
    } else {
        let bits = r.next();
        let d = f64::from_bits(bits);
        if d.is_finite() {
            d
        } else {
            1.5
        }
    }
}

fn opt(r: &mut Rng, v: i32) -> Option<i32> {
    if r.bug(3) {
        None
    } else {
        Some(v)
    }
}

/// A value that matches `t` (or, rarely, a mismatching one to exercise error paths).
fn rand_value(r: &mut Rng, t: i32) -> Option<Value<'static>> {
    if r.chance(10) {
        return None;
    }
    let leak_s = |s: String| -> std::borrow::Cow<'static, str> { std::borrow::Cow::Owned(s) };
    if r.bug(1) {
        return Some(Value::EmptyObject);
    }
    Some(match t {
        0 | 246 => Value::Decimal {
            value: leak_s(if r.bug(10) {
                "1.5€".into()
            } else {
                format!("{}.{}", r.below(100000), r.below(100))
            }),
        },
        1 | 2 | 3 | 8 | 9 | 16 => Value::Integer {
            value: leak_s(match r.below(6) {
                0 => "1".into(),
                1 => "2".into(),
                2 => "10086".into(),
                3 => format!("-{}", r.below(1 << 40)),
                4 => "١٢".into(),
                _ => format!("{}", r.next()),
            }),
        },
        4 | 5 => Value::Float {
            value: rand_double(r),
        },
        7 => Value::Timestamp {
            timestamp: r.below(2_000_000_000) as i64,
            millis: if r.bug(10) {
                *r.pick(&[-5, 1234567])
            } else {
                *r.pick(&[0, 1, 123, 999999])
            },
        },
        10..=14 => {
            let (h_lo, h_hi) = if t == 11 { (-900, 900) } else { (0, 23) };
            let year = r.i32_in(0, 12000);
            let month = r.i32_in(0, 12);
            let day = r.i32_in(0, 31);
            let hour = r.i32_in(h_lo, h_hi);
            let mut minute = r.i32_in(0, 59);
            let mut second = r.i32_in(0, 59);
            if t == 11 && r.chance(20) {
                minute = -minute;
            }
            if t == 11 && r.chance(20) {
                second = -second;
            }
            let millis = if r.chance(40) {
                None
            } else {
                Some(*r.pick(&[0, 1, 120, 999999, -7]))
            };
            Value::DateTime(DateTime {
                year: opt(r, year),
                month: opt(r, month),
                day: opt(r, day),
                hour: opt(r, hour),
                minute: opt(r, minute),
                second: opt(r, second),
                millis,
            })
        }
        15 | 253 | 254 => {
            let cs = if r.bug(5) {
                *r.pick(&ODD_CHARSETS)
            } else {
                *r.pick(&CHARSETS)
            };
            let bytes = rand_bytes(r);
            Value::Character {
                charset: cs.into(),
                value: Box::leak(bytes.into_boxed_slice()),
            }
        }
        255 => Value::BinaryGeometry(Box::leak(rand_bytes(r).into_boxed_slice())),
        249..=252 => Value::BinaryObject(Box::leak(rand_bytes(r).into_boxed_slice())),
        245 | 247 | 248 => Value::TextObject(leak_s(rand_string(r))),
        _ => Value::TextObject(leak_s(rand_string(r))),
    })
}

const TYPES: [i32; 30] = [
    0, 1, 2, 3, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 245, 246, 247, 248, 249, 250, 251, 252,
    253, 254, 255, 3, 253, 8,
];
const RARE_TYPES: [i32; 3] = [6, 17, 100];

fn rand_record(r: &mut Rng, i: usize) -> Record<'static> {
    let ncols = match r.below(10) {
        0 => 0,
        1 => r.below(70) as usize,
        _ => 1 + r.below(15) as usize,
    };
    let mut fields = Vec::new();
    for c in 0..ncols {
        let name = if r.chance(70) {
            format!(
                "{}{}",
                r.pick(&NAME_PARTS),
                if r.chance(50) {
                    c.to_string()
                } else {
                    String::new()
                }
            )
        } else {
            r.pick(&NAME_PARTS).to_string()
        };
        let t = if r.bug(2) {
            *r.pick(&RARE_TYPES)
        } else {
            *r.pick(&TYPES)
        };
        fields.push(Field {
            name: name.into(),
            data_type_number: t,
        });
    }
    let images = |r: &mut Rng| -> Union<Vec<Option<Value<'static>>>> {
        match r.below(20) {
            0 => Union::Null,
            1 if r.1 => Union::Str,
            _ => {
                let extra = r.below(3) as i64 - 1;
                let n = (fields.len() as i64 + extra).max(0) as usize;
                Union::Array(
                    (0..n)
                        .map(|k| {
                            let t = fields.get(k).map(|f| f.data_type_number).unwrap_or(3);
                            let t = if r.bug(2) { *r.pick(&TYPES) } else { t };
                            rand_value(r, t)
                        })
                        .collect(),
                )
            }
        }
    };
    let op = if r.chance(70) {
        r.below(3) as usize
    } else {
        r.below(17) as usize
    };
    let before = if op == 0 && r.chance(80) {
        Union::Null
    } else {
        images(r)
    };
    let after = if op == 2 && r.chance(80) {
        Union::Null
    } else {
        images(r)
    };
    let object_names: [Option<&str>; 13] = [
        Some("gym.rb_user"),
        Some("gym.rb_order"),
        Some("gym.public.t3"),
        Some("rb_user"),
        Some(""),
        None,
        Some("a.b.c.d"),
        Some("gym.rb_\"q\""),
        Some("gym.表"),
        Some("gym.rb\\u002Euser"),
        Some("gym."),
        Some("."),
        Some("gym.other"),
    ];
    let on = if r.chance(60) {
        *r.pick(&object_names[..3])
    } else {
        *r.pick(&object_names)
    };
    Record {
        id: if r.chance(5) {
            -(i as i64)
        } else {
            1_000_000 + i as i64
        },
        source_timestamp: 1_700_000_000 + i as i64,
        operation: op,
        object_name: on.map(|s| s.to_owned().into()),
        fields: if r.bug(3) {
            Union::Str
        } else if r.chance(3) {
            Union::Null
        } else {
            Union::Array(fields.clone())
        },
        before_images: before,
        after_images: after,
    }
}

/// One result line per (record, filter) – same format as XCheck.java.
pub fn result_line(bytes: &[u8], bus_ids: &str) -> String {
    let rec = match avro::decode(bytes) {
        Ok(r) => r,
        Err(_) => return "ERR".into(),
    };
    let f = Filter {
        focus_tables: Some(FOCUS_TABLES.into()),
        focus_bus_ids: bus_ids.into(),
    };
    match process(&rec, &f) {
        Err(_) => "ERR".into(),
        Ok(o) => {
            let mut s = format!("ID {}", o.record_id);
            if let Some((_, payload)) = o.send {
                let _ = write!(s, " SEND {payload}");
            }
            s
        }
    }
}

#[test]
#[ignore]
fn xcheck_generate() {
    let n: usize = std::env::var("XCHECK_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3000);
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("xcheck");
    let fx = dir.join("fixtures");
    let _ = std::fs::remove_dir_all(&fx);
    std::fs::create_dir_all(&fx).unwrap();
    let seed = std::env::var("XCHECK_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0x2545F4914F6CDD1Du64);
    let mut r = Rng(seed, true);
    let mut out = String::new();
    for i in 0..n {
        r.1 = r.chance(40);
        let rec = rand_record(&mut r, i);
        let mut bytes = enc::encode(&rec);
        if r.bug(1) {
            bytes.truncate(bytes.len() / 2); // corrupt payload
        }
        std::fs::write(fx.join(format!("{i:05}.avro")), &bytes).unwrap();
        for bus in FOCUS_BUS_IDS {
            out.push_str(&format!("{i:05} [{bus}] {}\n", result_line(&bytes, bus)));
        }
    }
    std::fs::write(dir.join("rust_out.txt"), out).unwrap();
}

/// Rust side of xcheck/XCheckTables.java (charset tables + Double.toString).
#[test]
#[ignore]
fn xcheck_tables() {
    use crate::convert::convert;
    use crate::jdouble::to_string as java_double_to_string;
    const CHARSETS: [&str; 37] = [
        "utf8", "utf8mb4", "latin1", "binary", "ascii", "gbk", "gb2312", "gb18030", "big5", "sjis",
        "cp932", "euckr", "ujis", "eucjpms", "latin2", "latin5", "latin7", "greek", "hebrew",
        "cp1250", "cp1251", "cp1256", "cp1257", "cp866", "koi8r", "koi8u", "tis620", "macroman",
        "armscii8", "dec8", "geostd8", "hp8", "swe7", "utf16", "utf16le", "ucs2", "utf32",
    ];
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("xcheck");
    let dec = |cs: &str, b: &[u8]| -> String {
        let v = Value::Character {
            charset: cs.to_owned().into(),
            value: b,
        };
        match convert(253, &v) {
            Ok(s) => s
                .chars()
                .map(|c| format!("{:x}", c as u32))
                .collect::<Vec<_>>()
                .join(" "),
            Err(_) => "ERR".into(),
        }
    };
    let mut names: Vec<&str> = CHARSETS.to_vec();
    names.extend([
        "UTF8",
        "UTF-8",
        "GBK",
        "Big5",
        "LATIN1",
        "utf8mb3",
        "",
        "x",
        "cp936",
        "windows-1252",
        "ISO-8859-1",
        "EUC-JP",
        "Shift_JIS",
        "GB18030",
        "MS932",
        "UTF-16BE",
        "UTF-32LE",
        "KOI8-U",
        "cp850",
        "keybcs2",
        "macce",
    ]);
    let mut r = Rng(0xD1B54A32D192ED03, true);
    let samples = [
        "张三李四abc",
        "中文テスト한국어",
        "Привет ÆØÅ €",
        "表情😀\u{1F600}",
        "ｶﾀｶﾅ─│",
        "ḿǹ\u{E7C7}\u{1E3F}",
    ];
    let mut inputs = String::new();
    let mut out = String::new();
    let emit = |cs: &str, b: &[u8], inputs: &mut String, out: &mut String| {
        let hx: String = b.iter().map(|x| format!("{x:02x}")).collect();
        let _ = writeln!(inputs, "{cs} {hx}");
        let _ = writeln!(out, "{cs} {hx} {}", dec(cs, b));
    };
    for cs in &names {
        for a in 0..256u32 {
            emit(cs, &[a as u8], &mut inputs, &mut out);
        }
        for a in 0x80..256u32 {
            for b in 0..256u32 {
                emit(cs, &[a as u8, b as u8], &mut inputs, &mut out);
            }
        }
        // random strings: valid text in a related encoding, spliced with random bytes
        let label = match *cs {
            "utf8" | "utf8mb4" | "UTF8" | "UTF-8" | "utf8mb3" => "utf-8",
            "gbk" | "GBK" | "cp936" | "gb2312" => "gbk",
            "gb18030" | "GB18030" => "gb18030",
            "big5" | "Big5" => "big5",
            "sjis" | "cp932" | "Shift_JIS" | "MS932" => "shift_jis",
            "ujis" | "eucjpms" | "EUC-JP" => "euc-jp",
            "euckr" => "euc-kr",
            "utf16" | "ucs2" | "UTF-16BE" => "utf-16be",
            "utf16le" => "utf-16le",
            _ => "windows-1252",
        };
        let enc = encoding_rs::Encoding::for_label(label.as_bytes())
            .unwrap()
            .output_encoding();
        for _ in 0..3000 {
            let text = *r.pick(&samples);
            let mut b: Vec<u8> = if label.starts_with("utf-16") {
                let be = label == "utf-16be";
                text.encode_utf16()
                    .flat_map(|u| if be { u.to_be_bytes() } else { u.to_le_bytes() })
                    .collect()
            } else {
                enc.encode(text).0.into_owned()
            };
            let cut = r.below(b.len() as u64 + 1) as usize;
            b.truncate(cut.max(1));
            for _ in 0..r.below(4) {
                let pos = r.below(b.len() as u64 + 1) as usize;
                b.insert(pos, r.next() as u8);
            }
            if r.chance(30) {
                b.extend((0..r.below(6)).map(|_| r.next() as u8));
            }
            emit(cs, &b, &mut inputs, &mut out);
        }
    }
    std::fs::write(dir.join("charsets_in.txt"), inputs).unwrap();
    std::fs::write(dir.join("rust_charsets.txt"), out).unwrap();

    let mut r = Rng(0x9E3779B97F4A7C15, true);
    let mut bits = String::new();
    let mut out = String::new();
    let n: usize = std::env::var("XCHECK_DOUBLES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);
    for i in 0..n {
        let x = match i % 4 {
            0 => r.next(),
            // "human" values: k / 10^p and k * 10^p
            1 => (r.below(100_000_000) as f64 / 10f64.powi(r.below(12) as i32)).to_bits(),
            2 => (r.below(100_000) as f64 * 10f64.powi(r.below(30) as i32)).to_bits(),
            _ => (f32::from_bits(r.next() as u32) as f64).to_bits(), // MySQL FLOAT columns
        };
        let d = f64::from_bits(x);
        let _ = writeln!(bits, "{x:016x}");
        let _ = writeln!(out, "{x:016x} {}", java_double_to_string(d));
    }
    std::fs::write(dir.join("doubles_in.txt"), bits).unwrap();
    std::fs::write(dir.join("rust_doubles.txt"), out).unwrap();
}
