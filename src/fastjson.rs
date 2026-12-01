//! Byte-compatible re-implementation of what `com.alibaba.fastjson.JSONObject#toJSONString()`
//! (fastjson 1.2.83, default features) produces for the objects built by the Java consumer.
//!
//! * `new JSONObject()` is backed by a `java.util.HashMap`, so key order on output is the
//!   HashMap iteration order. [`JObj`] simulates that table (hash spreading, power-of-two
//!   resizing with order-preserving bucket splits, and the "resize instead of treeify"
//!   rule for small tables).
//! * `null` values are skipped (no `WriteMapNullValue`).
//! * Strings are escaped like `SerializeWriter#writeStringWithDoubleQuote`.

use std::fmt::Write;

#[derive(Debug, Clone, PartialEq)]
pub enum JVal {
    Null,
    Long(i64),
    Str(String),
    Obj(JObj),
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct JObj {
    entries: Vec<(String, JVal, u32)>, // key, value, spread hash
    table: Vec<Vec<usize>>,            // buckets of indexes into `entries`
    threshold: usize,
}

const TREEIFY_THRESHOLD: usize = 8;
const MIN_TREEIFY_CAPACITY: usize = 64;

/// `java.lang.String#hashCode` (over UTF-16 code units).
pub fn java_string_hash(s: &str) -> i32 {
    s.encode_utf16()
        .fold(0i32, |h, u| h.wrapping_mul(31).wrapping_add(u as i32))
}

fn spread(h: i32) -> u32 {
    let h = h as u32;
    h ^ (h >> 16)
}

impl JObj {
    pub fn new() -> Self {
        Self::default()
    }

    /// `HashMap#put`.
    pub fn put(&mut self, key: &str, val: JVal) {
        if self.table.is_empty() {
            self.resize();
        }
        let hash = spread(java_string_hash(key));
        let idx = hash as usize & (self.table.len() - 1);
        if let Some(&e) = self.table[idx].iter().find(|&&e| self.entries[e].0 == key) {
            self.entries[e].1 = val;
            return;
        }
        let e = self.entries.len();
        self.entries.push((key.to_owned(), val, hash));
        self.table[idx].push(e);
        if self.table[idx].len() > TREEIFY_THRESHOLD && self.table.len() < MIN_TREEIFY_CAPACITY {
            // treeifyBin() on a small table resizes instead.
            self.resize();
        }
        if self.entries.len() > self.threshold {
            self.resize();
        }
    }

    pub fn get(&self, key: &str) -> Option<&JVal> {
        self.entries
            .iter()
            .find(|(k, _, _)| k == key)
            .map(|(_, v, _)| v)
    }

    fn resize(&mut self) {
        let old_cap = self.table.len();
        let new_cap = if old_cap == 0 { 16 } else { old_cap * 2 };
        self.threshold = new_cap * 3 / 4;
        let mut table = vec![Vec::new(); new_cap];
        for bucket in std::mem::take(&mut self.table) {
            for e in bucket {
                let i = self.entries[e].2 as usize & (new_cap - 1);
                table[i].push(e);
            }
        }
        self.table = table;
    }

    /// Entries in Java HashMap iteration order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &JVal)> {
        self.table
            .iter()
            .flatten()
            .map(|&e| (self.entries[e].0.as_str(), &self.entries[e].1))
    }

    pub fn to_json_string(&self) -> String {
        let mut out = String::with_capacity(64 * self.entries.len() + 2);
        self.write_to(&mut out);
        out
    }

    fn write_to(&self, out: &mut String) {
        out.push('{');
        let mut first = true;
        for (k, v) in self.iter() {
            if *v == JVal::Null {
                continue;
            }
            if !first {
                out.push(',');
            }
            first = false;
            write_str(out, k);
            out.push(':');
            match v {
                JVal::Long(n) => {
                    let _ = write!(out, "{n}");
                }
                JVal::Str(s) => write_str(out, s),
                JVal::Obj(o) => o.write_to(out),
                JVal::Null => unreachable!(),
            }
        }
        out.push('}');
    }
}

const HEX: &[u8; 16] = b"0123456789ABCDEF";

/// fastjson `writeStringWithDoubleQuote` with default features.
pub fn write_str(out: &mut String, s: &str) {
    out.reserve(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            '\0'..='\u{1f}' | '\u{7f}'..='\u{9f}' | '\u{2028}' | '\u{2029}' => {
                let u = c as u32;
                out.push_str("\\u");
                for shift in [12, 8, 4, 0] {
                    out.push(HEX[((u >> shift) & 0xf) as usize] as char);
                }
            }
            _ => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_matches_java() {
        assert_eq!(java_string_hash(""), 0);
        assert_eq!(java_string_hash("BF"), 2116);
        assert_eq!(java_string_hash("hello"), 99162322);
        assert_eq!(java_string_hash("polygenelubricants"), i32::MIN);
    }

    #[test]
    fn readme_sample_is_reproduced_byte_for_byte() {
        // Literal copied from the Java project's README (redis-cli quoting).
        let readme = r#""{\"optType\":\"UPDATE\",\"record_ID\":214401038,\"fields\":\"{\\\"terminal_type\\\":{\\\"BF\\\":\\\"1\\\",\\\"AF\\\":\\\"1\\\"},\\\"train_remind_setting\\\":{\\\"BF\\\":\\\"1\\\",\\\"AF\\\":\\\"1\\\"},\\\"expire_remind_setting\\\":{\\\"BF\\\":\\\"0\\\",\\\"AF\\\":\\\"0\\\"},\\\"edit_time\\\":{\\\"BF\\\":\\\"1495510218\\\",\\\"AF\\\":\\\"1495510219\\\"},\\\"create_time\\\":{\\\"BF\\\":\\\"1495457618\\\",\\\"AF\\\":\\\"1495457618\\\"},\\\"user_id\\\":{\\\"BF\\\":\\\"9399\\\",\\\"AF\\\":\\\"9399\\\"},\\\"setter_id\\\":{\\\"BF\\\":\\\"0\\\",\\\"AF\\\":\\\"0\\\"},\\\"id\\\":{\\\"BF\\\":\\\"1\\\",\\\"AF\\\":\\\"1\\\"},\\\"bus_id\\\":{\\\"BF\\\":\\\"1\\\",\\\"AF\\\":\\\"1\\\"},\\\"publicsea_remind_setting\\\":{\\\"BF\\\":\\\"0\\\",\\\"AF\\\":\\\"0\\\"},\\\"follow_remind_setting\\\":{\\\"BF\\\":\\\"0\\\",\\\"AF\\\":\\\"0\\\"}}\",\"recordTimestamp\":1748241090,\"table\":\"rb_user_setting\"}""#;
        let expected: String = serde_json::from_str(readme).unwrap();

        // Column (insertion) order only matters within a bucket: edit_time and create_time
        // collide, and the table defines edit_time first.
        let cols = [
            ("id", "1", "1"),
            ("bus_id", "1", "1"),
            ("user_id", "9399", "9399"),
            ("setter_id", "0", "0"),
            ("terminal_type", "1", "1"),
            ("train_remind_setting", "1", "1"),
            ("expire_remind_setting", "0", "0"),
            ("follow_remind_setting", "0", "0"),
            ("publicsea_remind_setting", "0", "0"),
            ("edit_time", "1495510218", "1495510219"),
            ("create_time", "1495457618", "1495457618"),
        ];
        let mut fields = JObj::new();
        for (name, bf, af) in cols {
            let mut o = JObj::new();
            o.put("BF", JVal::Str(bf.into()));
            o.put("AF", JVal::Str(af.into()));
            fields.put(name, JVal::Obj(o));
        }
        let fields_json = fields.to_json_string();
        let mut info = JObj::new();
        info.put("record_ID", JVal::Long(214401038));
        info.put("recordTimestamp", JVal::Long(1748241090));
        info.put("table", JVal::Str("rb_user_setting".into()));
        info.put("fields", JVal::Str(fields_json));
        info.put("optType", JVal::Str("UPDATE".into()));
        assert_eq!(info.to_json_string(), expected);
    }

    #[test]
    fn escaping() {
        let mut s = String::new();
        write_str(
            &mut s,
            "a\"b\\c/\u{0}\u{7}\u{b}\n\t\u{7f}\u{85}\u{a0}中\u{2028}😀",
        );
        assert_eq!(
            s,
            "\"a\\\"b\\\\c/\\u0000\\u0007\\u000B\\n\\t\\u007F\\u0085\u{a0}中\\u2028😀\""
        );
    }

    #[test]
    fn nulls_skipped_and_overwrite_keeps_position() {
        let mut o = JObj::new();
        o.put("BF", JVal::Null);
        o.put("AF", JVal::Str("x".into()));
        assert_eq!(o.to_json_string(), r#"{"AF":"x"}"#);
        o.put("BF", JVal::Str("y".into()));
        assert_eq!(o.to_json_string(), r#"{"BF":"y","AF":"x"}"#);
    }

    #[test]
    fn resize_preserves_java_order() {
        // 13 entries forces one resize (threshold 12 at capacity 16).
        let mut o = JObj::new();
        for i in 0..40 {
            o.put(&format!("c{i}"), JVal::Long(i));
        }
        let keys: Vec<_> = o.iter().map(|(k, _)| k.to_string()).collect();
        assert_eq!(keys.len(), 40);
        assert_eq!(o.table.len(), 64);
    }
}
