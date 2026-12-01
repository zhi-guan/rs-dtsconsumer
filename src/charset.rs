//! `new String(bytes, charsetName)` exactly as the JDK does it.
//!
//! * UTF-8 / US-ASCII / ISO-8859-1 / UTF-16 / UTF-32 are implemented natively, following
//!   the JDK decoders' malformed-input rules (how many bytes one U+FFFD replaces).
//! * Every other charset uses decode tables dumped from the JDK (`charsets.bin`, produced by
//!   `xcheck/GenCharsets.java`), which also record the JDK's error-length decisions; the
//!   GB18030 4-byte and EUC-JP 3-byte state machines are ported from the JDK decoders.
//! * Charset-name resolution mirrors `FieldValue#toString` (`Charset.forName`, falling
//!   back to `JDKEncodingMapper`); the MySQL-name resolutions are taken from the JDK too.

use anyhow::{bail, Result};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::OnceLock;

const REPL: char = '\u{FFFD}';

// ------------------------------------------------------------------------------------------
// UTF-8 (sun.nio.cs.UTF_8 / StringCoding)
// ------------------------------------------------------------------------------------------

fn not_cont(b: u8) -> bool {
    b & 0xc0 != 0x80
}

/// Decode like `new String(bytes, UTF_8)`. Valid input is borrowed.
pub fn utf8(b: &[u8]) -> Cow<'_, str> {
    if let Ok(s) = std::str::from_utf8(b) {
        return Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(b.len() + 8);
    let n = b.len();
    let mut i = 0;
    while i < n {
        let b1 = b[i];
        match b1 {
            0x00..=0x7f => {
                out.push(b1 as char);
                i += 1;
            }
            0xc2..=0xdf => {
                if n - i < 2 {
                    out.push(REPL);
                    break;
                }
                if not_cont(b[i + 1]) {
                    out.push(REPL);
                    i += 1;
                } else {
                    out.push(
                        char::from_u32(((b1 as u32 & 0x1f) << 6) | (b[i + 1] as u32 & 0x3f))
                            .unwrap(),
                    );
                    i += 2;
                }
            }
            0xe0..=0xef => {
                let mal3_2 = |b2: u8| (b1 == 0xe0 && b2 & 0xe0 == 0x80) || not_cont(b2);
                if n - i < 3 {
                    out.push(REPL);
                    if n - i > 1 && mal3_2(b[i + 1]) {
                        i += 1;
                        continue;
                    }
                    break;
                }
                let (b2, b3) = (b[i + 1], b[i + 2]);
                if mal3_2(b2) || not_cont(b3) {
                    out.push(REPL);
                    i += if mal3_2(b2) { 1 } else { 2 };
                    continue;
                }
                let c = ((b1 as u32 & 0x0f) << 12) | ((b2 as u32 & 0x3f) << 6) | (b3 as u32 & 0x3f);
                match char::from_u32(c) {
                    Some(ch) => out.push(ch),
                    None => out.push(REPL), // surrogate: one replacement for all 3 bytes
                }
                i += 3;
            }
            0xf0..=0xf7 => {
                let rem = n - i;
                let mal4_2 = |b2: u8| {
                    (b1 == 0xf0 && !(0x90..=0xbf).contains(&b2))
                        || (b1 == 0xf4 && b2 & 0xf0 != 0x80)
                        || not_cont(b2)
                };
                if rem < 4 {
                    out.push(REPL);
                    if b1 > 0xf4 || (rem > 1 && mal4_2(b[i + 1])) {
                        i += 1;
                        continue;
                    }
                    if rem > 2 && not_cont(b[i + 2]) {
                        i += 2;
                        continue;
                    }
                    break;
                }
                let (b2, b3, b4) = (b[i + 1], b[i + 2], b[i + 3]);
                let uc = ((b1 as u32 & 0x07) << 18)
                    | ((b2 as u32 & 0x3f) << 12)
                    | ((b3 as u32 & 0x3f) << 6)
                    | (b4 as u32 & 0x3f);
                if not_cont(b2)
                    || not_cont(b3)
                    || not_cont(b4)
                    || !(0x10000..=0x10ffff).contains(&uc)
                {
                    out.push(REPL);
                    // malformedN(4)
                    i += if b1 > 0xf4 || mal4_2(b2) {
                        1
                    } else if not_cont(b3) {
                        2
                    } else {
                        3
                    };
                    continue;
                }
                out.push(char::from_u32(uc).unwrap());
                i += 4;
            }
            _ => {
                out.push(REPL);
                i += 1;
            }
        }
    }
    Cow::Owned(out)
}

// ------------------------------------------------------------------------------------------
// UTF-16 / UTF-32 (sun.nio.cs.UnicodeDecoder / UTF_32Coder)
// ------------------------------------------------------------------------------------------

fn utf16(b: &[u8], mut be: bool, bom: bool) -> String {
    let unit = |be: bool, k: usize| -> u16 {
        if be {
            u16::from_be_bytes([b[k], b[k + 1]])
        } else {
            u16::from_le_bytes([b[k], b[k + 1]])
        }
    };
    let mut i = 0;
    if bom && b.len() >= 2 {
        match unit(true, 0) {
            0xfeff => i = 2,
            0xfffe => {
                be = false;
                i = 2
            }
            _ => {}
        }
    }
    let n = b.len();
    let mut out = String::with_capacity(n / 2 + 1);
    // sun.nio.cs.UnicodeDecoder
    while n - i > 1 {
        let c = unit(be, i);
        if c == 0xfffe {
            out.push(REPL); // reversed BOM inside the stream
            i += 2;
        } else if (0xd800..0xdc00).contains(&c) {
            if n - i - 2 < 2 {
                break; // underflow: the rest becomes one replacement
            }
            let c2 = unit(be, i + 2);
            if (0xdc00..0xe000).contains(&c2) {
                out.push(
                    char::from_u32(
                        0x10000 + (((c as u32) - 0xd800) << 10) + ((c2 as u32) - 0xdc00),
                    )
                    .unwrap(),
                );
            } else {
                out.push(REPL);
            }
            i += 4;
        } else if (0xdc00..0xe000).contains(&c) {
            out.push(REPL);
            i += 2;
        } else {
            out.push(char::from_u32(c as u32).unwrap());
            i += 2;
        }
    }
    if i < n {
        out.push(REPL);
    }
    out
}

fn utf32(b: &[u8], mut be: bool, bom: bool) -> String {
    let mut i = 0;
    if bom && b.len() >= 4 {
        match (b[0], b[1], b[2], b[3]) {
            (0, 0, 0xfe, 0xff) => i = 4,
            (0xff, 0xfe, 0, 0) => {
                be = false;
                i = 4
            }
            _ => {}
        }
    }
    let mut out = String::with_capacity(b.len() / 4 + 1);
    while i + 3 < b.len() {
        let w = [b[i], b[i + 1], b[i + 2], b[i + 3]];
        let u = if be {
            u32::from_be_bytes(w)
        } else {
            u32::from_le_bytes(w)
        };
        out.push(char::from_u32(u).unwrap_or(REPL));
        i += 4;
    }
    if i < b.len() {
        out.push(REPL);
    }
    out
}

// ------------------------------------------------------------------------------------------
// Table-driven charsets (generated from the JDK)
// ------------------------------------------------------------------------------------------

pub struct Table {
    kind: u8,
    single: [u16; 256],
    rows: Vec<Option<Box<[u16; 256]>>>, // indexed by lead byte
    /// kind 1: GB18030 4-byte BMP forms; kind 2: EUC-JP `8F b2 b3` (JIS X 0212)
    extra: Vec<u16>,
}

struct Tables {
    by_name: HashMap<String, Table>,
    mysql_alias: HashMap<String, String>,
}

static TABLES_BIN: &[u8] = include_bytes!("charsets.bin");

fn tables() -> &'static Tables {
    static T: OnceLock<Tables> = OnceLock::new();
    T.get_or_init(|| parse_tables(TABLES_BIN).expect("corrupt charsets.bin"))
}

struct Cursor {
    d: &'static [u8],
    p: usize,
}

impl Cursor {
    fn bytes(&mut self, n: usize) -> Option<&'static [u8]> {
        let s = self.d.get(self.p..self.p + n)?;
        self.p += n;
        Some(s)
    }
    fn u8(&mut self) -> Option<u8> {
        Some(self.bytes(1)?[0])
    }
    fn u16(&mut self) -> Option<u16> {
        let s = self.bytes(2)?;
        Some(u16::from_be_bytes([s[0], s[1]]))
    }
    /// `DataOutputStream#writeUTF` (names are ASCII)
    fn string(&mut self) -> Option<String> {
        let l = self.u16()? as usize;
        Some(String::from_utf8_lossy(self.bytes(l)?).into_owned())
    }
}

fn parse_tables(d: &'static [u8]) -> Option<Tables> {
    let mut c = Cursor { d, p: 0 };
    if c.bytes(4)? != b"JCS1" {
        return None;
    }
    let mut by_name = HashMap::new();
    for _ in 0..c.u16()? {
        let name = c.string()?;
        let kind = c.u8()?;
        let mut single = [0u16; 256];
        for s in single.iter_mut() {
            *s = c.u16()?;
        }
        let mut rows: Vec<Option<Box<[u16; 256]>>> = (0..256).map(|_| None).collect();
        for _ in 0..c.u16()? {
            let lead = c.u8()? as usize;
            let mut row = Box::new([0u16; 256]);
            for v in row.iter_mut() {
                *v = c.u16()?;
            }
            rows[lead] = Some(row);
        }
        let extra_len = match kind {
            1 => 4 * 10 * 126 * 10,
            2 => 128 * 128,
            _ => 0,
        };
        let mut extra = Vec::with_capacity(extra_len);
        for _ in 0..extra_len {
            extra.push(c.u16()?);
        }
        by_name.insert(
            name,
            Table {
                kind,
                single,
                rows,
                extra,
            },
        );
    }
    let mut mysql_alias = HashMap::new();
    for _ in 0..c.u16()? {
        let k = c.string()?;
        let v = c.string()?;
        mysql_alias.insert(k, v);
    }
    Some(Tables {
        by_name,
        mysql_alias,
    })
}

const ERR2: u16 = 0xffff;
const ERR1: u16 = 0xfffe;

fn decode_table(t: &Table, b: &[u8]) -> String {
    let mut out = String::with_capacity(b.len());
    let n = b.len();
    let mut i = 0;
    let push16 = |out: &mut String, v: u16| out.push(char::from_u32(v as u32).unwrap_or(REPL));
    while i < n {
        let b1 = b[i];
        let s = t.single[b1 as usize];
        if s != 0xfffd {
            push16(&mut out, s);
            i += 1;
            continue;
        }
        // sun.nio.cs.GB18030: b2 in 30-39 starts a 4-byte form
        if t.kind == 1
            && (0x81..=0xfe).contains(&b1)
            && i + 1 < n
            && (0x30..=0x39).contains(&b[i + 1])
        {
            if n - i < 4 {
                out.push(REPL);
                break;
            }
            let (b2, b3, b4) = (b[i + 1] as usize, b[i + 2] as usize, b[i + 3] as usize);
            if !(0x81..=0xfe).contains(&b3) {
                out.push(REPL);
                i += 3;
                continue;
            }
            i += 4;
            if !(0x30..=0x39).contains(&b4) {
                out.push(REPL);
                continue;
            }
            let b1 = b1 as usize;
            match b1 {
                0x81..=0x84 => {
                    let idx =
                        (((b1 - 0x81) * 10 + (b2 - 0x30)) * 126 + (b3 - 0x81)) * 10 + (b4 - 0x30);
                    push16(&mut out, t.extra[idx]);
                }
                0x90..=0xe3 => {
                    let cp = 0x10000
                        + (((b1 - 0x90) * 10 + (b2 - 0x30)) * 1260 + (b3 - 0x81) * 10 + (b4 - 0x30))
                            as u32;
                    out.push(char::from_u32(cp).unwrap_or(REPL));
                }
                _ => out.push(REPL),
            }
            continue;
        }
        // sun.nio.cs.EUC_JP: 8F introduces a 3-byte JIS X 0212 form
        if t.kind == 2 && b1 == 0x8f {
            if n - i < 3 {
                out.push(REPL);
                break;
            }
            let (b2, b3) = (b[i + 1] as usize, b[i + 2] as usize);
            i += 3;
            if b2 >= 0x80 && b3 >= 0x80 {
                push16(&mut out, t.extra[(b2 - 0x80) * 128 + (b3 - 0x80)]);
            } else {
                out.push(REPL);
            }
            continue;
        }
        if i + 1 >= n {
            out.push(REPL);
            break;
        }
        match t.rows[b1 as usize].as_ref().map(|r| r[b[i + 1] as usize]) {
            None | Some(ERR1) => {
                out.push(REPL);
                i += 1;
            }
            Some(ERR2) => {
                out.push(REPL);
                i += 2;
            }
            Some(c) => {
                push16(&mut out, c);
                i += 2;
            }
        }
    }
    out
}

// ------------------------------------------------------------------------------------------
// Name resolution
// ------------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Cs {
    Utf8,
    Ascii,
    Latin1,
    Utf16,
    Utf16Be,
    Utf16Le,
    Utf32,
    Utf32Be,
    Utf32Le,
    Table(&'static Table),
}

fn by_canonical(name: &str) -> Option<Cs> {
    Some(match name {
        "UTF-8" => Cs::Utf8,
        "US-ASCII" => Cs::Ascii,
        "ISO-8859-1" => Cs::Latin1,
        "UTF-16" => Cs::Utf16,
        "UTF-16BE" => Cs::Utf16Be,
        "UTF-16LE" => Cs::Utf16Le,
        "UTF-32" => Cs::Utf32,
        "UTF-32BE" => Cs::Utf32Be,
        "UTF-32LE" => Cs::Utf32Le,
        other => Cs::Table(tables().by_name.get(other)?),
    })
}

/// `Charset.forName(name)` for the aliases relevant here (case-insensitive) → canonical name.
fn java_alias(name: &str) -> Option<&'static str> {
    let n = name.to_ascii_lowercase();
    Some(match n.as_str() {
        "utf-8" | "utf8" | "unicode-1-1-utf-8" => "UTF-8",
        "us-ascii" | "ascii" | "iso646-us" | "ascii7" | "646" | "default" | "cp367" | "csascii"
        | "ibm367" | "iso_646.irv:1983" | "ansi_x3.4-1968" | "iso-ir-6" | "us"
        | "ansi_x3.4-1986" | "iso_646.irv:1991" => "US-ASCII",
        "iso-8859-1" | "latin1" | "l1" | "iso8859_1" | "iso_8859_1" | "8859_1" | "iso8859-1"
        | "cp819" | "ibm819" | "ibm-819" | "csisolatin1" | "iso-ir-100" | "819"
        | "iso_8859-1:1987" | "iso_8859-1" => "ISO-8859-1",
        "utf-16" | "utf_16" | "utf16" | "unicode" => "UTF-16",
        "utf-16be" | "utf_16be" | "iso-10646-ucs-2" | "x-utf-16be" | "unicodebigunmarked" => {
            "UTF-16BE"
        }
        "utf-16le" | "utf_16le" | "x-utf-16le" | "unicodelittleunmarked" => "UTF-16LE",
        "utf-32" | "utf_32" | "utf32" => "UTF-32",
        "utf-32be" | "utf_32be" | "x-utf-32be" => "UTF-32BE",
        "utf-32le" | "utf_32le" | "x-utf-32le" => "UTF-32LE",
        "gbk" | "cp936" | "windows-936" | "x-gbk" => "GBK",
        "gb2312" | "euc-cn" | "euccn" | "x-euc-cn" | "euc_cn" | "gb2312-80" | "gb2312-1980" => {
            "GB2312"
        }
        "gb18030" | "gb18030-2000" => "GB18030",
        "big5" | "csbig5" => "Big5",
        "windows-1250" | "cp1250" | "cp5346" => "windows-1250",
        "windows-1251" | "cp1251" | "cp5347" | "ansi-1251" => "windows-1251",
        "windows-1252" | "cp1252" | "cp5348" => "windows-1252",
        "windows-1253" | "cp1253" | "cp5349" => "windows-1253",
        "windows-1254" | "cp1254" | "cp5350" => "windows-1254",
        "windows-1255" | "cp1255" | "cp5351" => "windows-1255",
        "windows-1256" | "cp1256" | "cp5352" => "windows-1256",
        "windows-1257" | "cp1257" | "cp5353" => "windows-1257",
        "windows-1258" | "cp1258" | "cp5354" => "windows-1258",
        "shift_jis" | "sjis" | "shift-jis" | "ms_kanji" | "x-sjis" | "csshiftjis" => "Shift_JIS",
        "windows-31j" | "ms932" | "windows-932" | "cswindows31j" => "windows-31j",
        "x-ibm942c" | "ibm942c" | "cp942c" | "cp932" | "942c" => "x-IBM942C",
        "euc-jp"
        | "eucjis"
        | "eucjp"
        | "euc_jp"
        | "x-euc-jp"
        | "x-eucjp"
        | "cseucpkdfmtjapanese"
        | "extended_unix_code_packed_format_for_japanese" => "EUC-JP",
        "x-eucjp-open" | "eucjp-open" | "euc_jp_solaris" => "x-eucJP-Open",
        "euc-kr" | "ksc5601" | "euckr" | "euc_kr" | "ksc5601-1987" | "ks_c_5601-1987"
        | "ksc_5601" | "cseuckr" | "5601" => "EUC-KR",
        "koi8-r" | "koi8_r" | "koi8" | "cskoi8r" => "KOI8-R",
        "koi8-u" => "KOI8-U",
        "iso-8859-2" | "latin2" | "l2" | "iso8859_2" | "iso_8859_2" | "iso8859-2" | "8859_2"
        | "iso-ir-101" | "csisolatin2" | "iso_8859-2" | "iso_8859-2:1987" | "ibm912"
        | "ibm-912" | "cp912" | "912" => "ISO-8859-2",
        "iso-8859-7" | "greek" | "greek8" | "elot_928" | "ecma-118" | "iso8859_7"
        | "iso_8859_7" | "iso8859-7" | "8859_7" | "iso-ir-126" | "csisolatingreek"
        | "iso_8859-7" | "iso_8859-7:1987" | "sun_eu_greek" | "ibm813" | "ibm-813" | "813"
        | "cp813" => "ISO-8859-7",
        "iso-8859-8" | "hebrew" | "iso8859_8" | "iso_8859_8" | "iso8859-8" | "8859_8"
        | "iso-ir-138" | "csisolatinhebrew" | "iso_8859-8" | "iso_8859-8:1988" | "ibm916"
        | "ibm-916" | "cp916" | "916" => "ISO-8859-8",
        "iso-8859-9" | "latin5" | "l5" | "iso8859_9" | "iso_8859_9" | "iso8859-9" | "8859_9"
        | "iso-ir-148" | "csisolatin5" | "iso_8859-9" | "iso_8859-9:1989" | "ibm920"
        | "ibm-920" | "cp920" | "920" => "ISO-8859-9",
        "iso-8859-13" | "iso8859_13" | "8859_13" | "iso_8859-13" | "iso8859-13" | "iso_8859_13" => {
            "ISO-8859-13"
        }
        "ibm866" | "cp866" | "ibm-866" | "866" | "csibm866" => "IBM866",
        "ibm850" | "cp850" | "ibm-850" | "850" | "cspc850multilingual" => "IBM850",
        "ibm852" | "cp852" | "ibm-852" | "852" | "cspcp852" => "IBM852",
        "tis-620" | "tis620" | "tis620.2533" => "TIS-620",
        "x-macroman" | "macroman" => "x-MacRoman",
        "x-maccentraleurope" | "maccentraleurope" => "x-MacCentralEurope",
        _ => return None,
    })
}

/// `JDKEncodingMapper` (case-sensitive).
fn mysql_mapped(name: &str) -> Option<&'static str> {
    Some(match name {
        "armscii8" | "dec8" | "geostd8" | "hp8" | "latin1" | "swe7" => "WINDOWS-1252",
        "ascii" => "US-ASCII",
        "big5" => "BIG5",
        "binary" => "ISO-8859-1",
        "cp1250" => "WINDOWS-1250",
        "cp1251" => "WINDOWS-1251",
        "cp1256" => "WINDOWS-1256",
        "cp1257" => "WINDOWS-1257",
        "cp850" => "IBM850",
        "cp852" | "keybcs2" => "IBM852",
        "cp866" => "IBM866",
        "cp932" => "WINDOWS-31J",
        "eucjpms" => "X-EUCJP-OPEN",
        "euckr" => "EUC-KR",
        "gb2312" => "GB2312",
        "gbk" => "GBK",
        "greek" => "ISO-8859-7",
        "hebrew" => "ISO-8859-8",
        "koi8r" | "koi8u" => "KOI8-R",
        "latin2" => "ISO-8859-2",
        "latin5" => "ISO-8859-9",
        "latin7" => "ISO-8859-13",
        "macce" => "X-MACCENTRALEUROPE",
        "macroman" => "X-MACROMAN",
        "sjis" => "SHIFT_JIS",
        "tis620" => "TIS-620",
        "ujis" => "EUC-JP",
        "utf16" | "ucs2" => "UTF-16",
        "utf16le" => "UTF-16LE",
        "utf32" => "UTF-32",
        "utf8" | "utf8mb4" => "UTF-8",
        _ => return None,
    })
}

fn resolve(encoding: &str) -> Result<Cs> {
    let found = |canon: &str| by_canonical(canon);
    if let Some(cs) = tables().mysql_alias.get(encoding).and_then(|c| found(c)) {
        return Ok(cs);
    }
    let enc = if encoding == "utf8mb4" {
        "utf8"
    } else {
        encoding
    };
    if let Some(cs) = java_alias(enc).and_then(found) {
        return Ok(cs);
    }
    match mysql_mapped(encoding) {
        None => bail!("Unsupported encoding: {encoding}"),
        Some(mapped) => match java_alias(mapped).and_then(found) {
            Some(cs) => Ok(cs),
            None => bail!("Unsupported encoding: origin {encoding}, mapped {mapped}"),
        },
    }
}

/// `FieldValue#toString()` for a FieldValue with the given encoding.
pub fn decode(encoding: &str, b: &[u8]) -> Result<String> {
    Ok(match resolve(encoding)? {
        Cs::Utf8 => utf8(b).into_owned(),
        Cs::Ascii => b
            .iter()
            .map(|&x| if x < 0x80 { x as char } else { REPL })
            .collect(),
        Cs::Latin1 => b.iter().map(|&x| x as char).collect(),
        Cs::Utf16 => utf16(b, true, true),
        Cs::Utf16Be => utf16(b, true, false),
        Cs::Utf16Le => utf16(b, false, false),
        Cs::Utf32 => utf32(b, true, true),
        Cs::Utf32Be => utf32(b, true, false),
        Cs::Utf32Le => utf32(b, false, false),
        Cs::Table(t) => decode_table(t, b),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_load() {
        assert!(tables().by_name.len() >= 30);
        assert_eq!(
            tables().mysql_alias.get("cp932").map(String::as_str),
            Some("x-IBM942C")
        );
    }

    #[test]
    fn utf8_like_jdk() {
        assert_eq!(utf8("张三".as_bytes()), "张三");
        assert_eq!(utf8(&[0xed, 0xa0, 0x80]), "\u{FFFD}"); // encoded surrogate = 1 replacement
        assert_eq!(utf8(&[0xe4, 0xb8]), "\u{FFFD}"); // truncated tail = 1 replacement
        assert_eq!(utf8(&[0xe4, 0x41]), "\u{FFFD}A");
        assert_eq!(utf8(&[0xc0, 0x80]), "\u{FFFD}\u{FFFD}");
    }

    #[test]
    fn legacy() {
        assert_eq!(decode("gbk", &[0xd5, 0xc5, 0x41]).unwrap(), "张A");
        assert_eq!(decode("latin1", &[0x80]).unwrap(), "\u{80}");
        assert_eq!(decode("cp1252", &[0x80]).unwrap(), "€");
        assert!(decode("utf8mb3", b"x").is_err());
    }
}
