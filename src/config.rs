//! A faithful port of `java.util.Properties#load(InputStream)`.
//!
//! The input stream is decoded as ISO-8859-1 (exactly like Java does), so a config
//! file written in UTF-8 produces the same (mangled) strings the Java version saw.

use anyhow::{bail, Result};
use std::collections::HashMap;

#[derive(Debug, Default, Clone)]
pub struct Props {
    map: HashMap<String, String>,
}

fn is_ws(c: char) -> bool {
    c == ' ' || c == '\t' || c == '\x0c'
}

impl Props {
    pub fn load(bytes: &[u8]) -> Result<Props> {
        let text: String = bytes.iter().map(|&b| b as char).collect();
        let lines = natural_lines(&text);
        let mut map = HashMap::new();
        let mut idx = 0;
        while idx < lines.len() {
            let first = lines[idx].trim_start_matches(is_ws);
            idx += 1;
            if first.is_empty() || first.starts_with('#') || first.starts_with('!') {
                continue;
            }
            let mut logical = String::from(first);
            let mut seg_continues = odd_trailing_backslashes(first);
            while seg_continues {
                logical.pop();
                if idx >= lines.len() {
                    break;
                }
                let next = lines[idx].trim_start_matches(is_ws);
                idx += 1;
                logical.push_str(next);
                seg_continues = odd_trailing_backslashes(next);
            }
            let (k, v) = split_kv(&logical)?;
            map.insert(k, v);
        }
        Ok(Props { map })
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.map.get(key).map(|s| s.as_str())
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &String)> {
        self.map.iter()
    }
}

fn natural_lines(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let b = text.as_bytes();
    let mut start = 0;
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'\n' => {
                out.push(&text[start..i]);
                i += 1;
                start = i;
            }
            b'\r' => {
                out.push(&text[start..i]);
                i += 1;
                if i < b.len() && b[i] == b'\n' {
                    i += 1;
                }
                start = i;
            }
            _ => i += 1,
        }
    }
    if start < b.len() {
        out.push(&text[start..]);
    }
    out
}

fn odd_trailing_backslashes(s: &str) -> bool {
    s.chars().rev().take_while(|&c| c == '\\').count() % 2 == 1
}

fn split_kv(line: &str) -> Result<(String, String)> {
    let chars: Vec<char> = line.chars().collect();
    let limit = chars.len();
    let mut key_len = 0;
    let mut value_start = limit;
    let mut has_sep = false;
    let mut preceding_backslash = false;
    while key_len < limit {
        let c = chars[key_len];
        if (c == '=' || c == ':') && !preceding_backslash {
            value_start = key_len + 1;
            has_sep = true;
            break;
        } else if is_ws(c) && !preceding_backslash {
            value_start = key_len + 1;
            break;
        }
        if c == '\\' {
            preceding_backslash = !preceding_backslash;
        } else {
            preceding_backslash = false;
        }
        key_len += 1;
    }
    while value_start < limit {
        let c = chars[value_start];
        if !is_ws(c) {
            if !has_sep && (c == '=' || c == ':') {
                has_sep = true;
            } else {
                break;
            }
        }
        value_start += 1;
    }
    Ok((
        load_convert(&chars[..key_len])?,
        load_convert(&chars[value_start.min(limit)..])?,
    ))
}

fn load_convert(chars: &[char]) -> Result<String> {
    let mut out = String::with_capacity(chars.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        if c != '\\' {
            out.push(c);
            continue;
        }
        if i >= chars.len() {
            // Java: a lone trailing backslash is dropped (it was a continuation marker).
            break;
        }
        let c = chars[i];
        i += 1;
        match c {
            'u' => {
                let mut v: u32 = 0;
                for _ in 0..4 {
                    let Some(&h) = chars.get(i) else {
                        bail!("Malformed \\uxxxx encoding.");
                    };
                    i += 1;
                    let Some(d) = h.to_digit(16) else {
                        bail!("Malformed \\uxxxx encoding.");
                    };
                    v = (v << 4) + d;
                }
                // Java keeps UTF-16 units; lone surrogates cannot be represented here.
                out.push(char::from_u32(v).unwrap_or('\u{FFFD}'));
            }
            't' => out.push('\t'),
            'r' => out.push('\r'),
            'n' => out.push('\n'),
            'f' => out.push('\x0c'),
            other => out.push(other),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_properties_semantics() {
        let src = b"# comment\n! also comment\n  redis_host=127.0.0.1\nbroker_url= dts.example.com:18001\nkey2 : v2 \nkey3 v3\nmulti=a,\\\n    b,\\\n  c\nesc=\\u0041\\tz\nempty=\ncolon\\:key=1\n";
        let p = Props::load(src).unwrap();
        assert_eq!(p.get("redis_host"), Some("127.0.0.1"));
        assert_eq!(p.get("broker_url"), Some("dts.example.com:18001"));
        assert_eq!(p.get("key2"), Some("v2 "));
        assert_eq!(p.get("key3"), Some("v3"));
        assert_eq!(p.get("multi"), Some("a,b,c"));
        assert_eq!(p.get("esc"), Some("A\tz"));
        assert_eq!(p.get("empty"), Some(""));
        assert_eq!(p.get("colon:key"), Some("1"));
        assert_eq!(p.get("missing"), None);
    }

    #[test]
    fn latin1_decoding() {
        let p = Props::load("k=队".as_bytes()).unwrap();
        assert_eq!(p.get("k").unwrap().chars().count(), 3);
    }
}
