use std::fmt::Write as _;
use std::ops::Index;

const MAX_DEPTH: usize = 128;
static NULL_VALUE: JsonValue = JsonValue::Null;

/// Minimal JSON value representation without `BTreeMap` or float formatting bloat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    RawNumber(String),
    Str(String),
    Array(Vec<JsonValue>),
    Object(Vec<(String, JsonValue)>),
    Raw(String),
}

impl JsonValue {
    pub fn object(pairs: Vec<(&str, JsonValue)>) -> Self {
        Self::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            Self::UInt(n) => i64::try_from(*n).ok(),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::UInt(n) => Some(*n),
            Self::Int(n) => u64::try_from(*n).ok(),
            _ => None,
        }
    }

    pub fn as_usize(&self) -> Option<usize> {
        self.as_u64().and_then(|n| usize::try_from(n).ok())
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[JsonValue]> {
        match self {
            Self::Array(arr) => Some(arr.as_slice()),
            _ => None,
        }
    }

    pub fn as_object(&self) -> Option<&[(String, JsonValue)]> {
        match self {
            Self::Object(pairs) => Some(pairs.as_slice()),
            _ => None,
        }
    }

    pub fn get(&self, key: &str) -> Option<&JsonValue> {
        let pairs = self.as_object()?;
        pairs.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    pub fn to_json_string(&self) -> String {
        let mut out = String::new();
        self.write_json(&mut out);
        out
    }

    pub fn write_json(&self, out: &mut String) {
        match self {
            Self::Array(items) => write_array(items, out),
            Self::Object(pairs) => write_object(pairs, out),
            Self::Str(s) => write_escaped_str(out, s),
            _ => self.write_scalar(out),
        }
    }

    fn write_scalar(&self, out: &mut String) {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(true) => out.push_str("true"),
            Self::Bool(false) => out.push_str("false"),
            Self::Int(n) => {
                let _ = write!(out, "{n}");
            }
            Self::UInt(n) => {
                let _ = write!(out, "{n}");
            }
            Self::RawNumber(raw) | Self::Raw(raw) => out.push_str(raw),
            _ => {}
        }
    }
}

impl Index<&str> for JsonValue {
    type Output = JsonValue;

    fn index(&self, key: &str) -> &Self::Output {
        self.get(key).unwrap_or(&NULL_VALUE)
    }
}

impl Index<usize> for JsonValue {
    type Output = JsonValue;

    fn index(&self, idx: usize) -> &Self::Output {
        self.as_array()
            .and_then(|arr| arr.get(idx))
            .unwrap_or(&NULL_VALUE)
    }
}

impl PartialEq<&str> for JsonValue {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == Some(*other)
    }
}

impl PartialEq<i64> for JsonValue {
    fn eq(&self, other: &i64) -> bool {
        self.as_i64() == Some(*other)
    }
}

impl PartialEq<bool> for JsonValue {
    fn eq(&self, other: &bool) -> bool {
        self.as_bool() == Some(*other)
    }
}

fn write_array(items: &[JsonValue], out: &mut String) {
    out.push('[');
    for (idx, item) in items.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        item.write_json(out);
    }
    out.push(']');
}

fn write_object(pairs: &[(String, JsonValue)], out: &mut String) {
    out.push('{');
    for (idx, (k, v)) in pairs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_escaped_str(out, k);
        out.push(':');
        v.write_json(out);
    }
    out.push('}');
}

fn escaped_literal(ch: char) -> Option<&'static str> {
    match ch {
        '"' => Some("\\\""),
        '\\' => Some("\\\\"),
        '\x08' => Some("\\b"),
        '\x0c' => Some("\\f"),
        '\n' => Some("\\n"),
        '\r' => Some("\\r"),
        '\t' => Some("\\t"),
        _ => None,
    }
}

pub fn write_escaped_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        if let Some(lit) = escaped_literal(ch) {
            out.push_str(lit);
        } else if (ch as u32) < 0x20 {
            let _ = write!(out, "\\u{:04x}", ch as u32);
        } else {
            out.push(ch);
        }
    }
    out.push('"');
}

/// Parses an RFC 8259 JSON document from UTF-8 bytes.
pub fn parse_json(input: &[u8]) -> Result<JsonValue, String> {
    let mut p = Parser { bytes: input, pos: 0 };
    p.skip_ws();
    let val = p.parse_value(0)?;
    p.skip_ws();
    if p.pos != p.bytes.len() {
        return Err(format!("trailing bytes at offset {}", p.pos));
    }
    Ok(val)
}

pub fn obj_req_str(obj: &JsonValue, key: &str) -> Result<String, String> {
    let pairs = obj
        .as_object()
        .ok_or_else(|| "expected JSON object".to_string())?;
    let val = pairs
        .iter()
        .rev()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v)
        .ok_or_else(|| format!("missing field {key}"))?;
    val.as_str()
        .map(str::to_string)
        .ok_or_else(|| format!("field {key} must be a string"))
}

fn obj_opt_val<'a>(obj: &'a JsonValue, key: &str) -> Result<Option<&'a JsonValue>, String> {
    let pairs = obj
        .as_object()
        .ok_or_else(|| "expected JSON object".to_string())?;
    let Some((_, val)) = pairs.iter().rev().find(|(k, _)| k == key) else {
        return Ok(None);
    };
    Ok((!val.is_null()).then_some(val))
}

pub fn obj_opt_str(obj: &JsonValue, key: &str) -> Result<Option<String>, String> {
    let Some(val) = obj_opt_val(obj, key)? else {
        return Ok(None);
    };
    val.as_str()
        .map(|s| Some(s.to_string()))
        .ok_or_else(|| format!("field {key} must be a string"))
}

pub fn obj_opt_i64(obj: &JsonValue, key: &str) -> Result<Option<i64>, String> {
    let Some(val) = obj_opt_val(obj, key)? else {
        return Ok(None);
    };
    val.as_i64()
        .map(Some)
        .ok_or_else(|| format!("field {key} must be an integer"))
}

pub fn obj_opt_u64(obj: &JsonValue, key: &str) -> Result<Option<u64>, String> {
    let Some(val) = obj_opt_val(obj, key)? else {
        return Ok(None);
    };
    val.as_u64()
        .map(Some)
        .ok_or_else(|| format!("field {key} must be a non-negative integer"))
}

pub fn obj_opt_usize(obj: &JsonValue, key: &str) -> Result<Option<usize>, String> {
    obj_opt_u64(obj, key)?
        .map(|n| usize::try_from(n).map_err(|_| format!("field {key} out of range")))
        .transpose()
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn next(&mut self) -> Result<u8, String> {
        let b = self
            .peek()
            .ok_or_else(|| format!("unexpected EOF at offset {}", self.pos))?;
        self.pos += 1;
        Ok(b)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }

    fn expect_literal(&mut self, lit: &[u8]) -> Result<(), String> {
        if self.bytes.get(self.pos..self.pos + lit.len()) == Some(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err(format!("invalid literal at offset {}", self.pos))
        }
    }

    fn parse_literal(&mut self, b: u8) -> Result<JsonValue, String> {
        match b {
            b'n' => {
                self.expect_literal(b"null")?;
                Ok(JsonValue::Null)
            }
            b't' => {
                self.expect_literal(b"true")?;
                Ok(JsonValue::Bool(true))
            }
            b'f' => {
                self.expect_literal(b"false")?;
                Ok(JsonValue::Bool(false))
            }
            other => Err(format!("unexpected byte 0x{other:02x} at offset {}", self.pos)),
        }
    }

    fn parse_value(&mut self, depth: usize) -> Result<JsonValue, String> {
        if depth > MAX_DEPTH {
            return Err("JSON nesting depth exceeded".to_string());
        }
        let b = self
            .peek()
            .ok_or_else(|| format!("unexpected EOF at offset {}", self.pos))?;
        match b {
            b'"' => self.parse_string().map(JsonValue::Str),
            b'[' => self.parse_array(depth + 1),
            b'{' => self.parse_object(depth + 1),
            b'-' | b'0'..=b'9' => self.parse_number(),
            other => self.parse_literal(other),
        }
    }

    fn parse_array(&mut self, depth: usize) -> Result<JsonValue, String> {
        self.pos += 1;
        self.skip_ws();
        let mut items = Vec::new();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            self.skip_ws();
            items.push(self.parse_value(depth)?);
            self.skip_ws();
            match self.next()? {
                b',' => continue,
                b']' => return Ok(JsonValue::Array(items)),
                other => {
                    return Err(format!(
                        "expected ',' or ']' at offset {}, got 0x{other:02x}",
                        self.pos - 1
                    ));
                }
            }
        }
    }

    fn parse_object_entry(&mut self, depth: usize) -> Result<(String, JsonValue), String> {
        self.skip_ws();
        if self.peek() != Some(b'"') {
            return Err(format!("expected object key string at offset {}", self.pos));
        }
        let key = self.parse_string()?;
        self.skip_ws();
        if self.next()? != b':' {
            return Err(format!("expected ':' at offset {}", self.pos - 1));
        }
        self.skip_ws();
        let val = self.parse_value(depth)?;
        Ok((key, val))
    }

    fn parse_object(&mut self, depth: usize) -> Result<JsonValue, String> {
        self.pos += 1;
        self.skip_ws();
        let mut pairs: Vec<(String, JsonValue)> = Vec::new();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(pairs));
        }
        loop {
            let (key, val) = self.parse_object_entry(depth)?;
            insert_object_pair(&mut pairs, key, val);
            self.skip_ws();
            match self.next()? {
                b',' => continue,
                b'}' => return Ok(JsonValue::Object(pairs)),
                other => {
                    return Err(format!(
                        "expected ',' or '}}' at offset {}, got 0x{other:02x}",
                        self.pos - 1
                    ));
                }
            }
        }
    }

    fn parse_string(&mut self) -> Result<String, String> {
        self.pos += 1;
        let mut raw = Vec::new();
        loop {
            let b = self.next()?;
            if b == b'"' {
                return String::from_utf8(raw)
                    .map_err(|_| "invalid UTF-8 inside JSON string".to_string());
            }
            if b < 0x20 {
                return Err(format!("unescaped control char 0x{b:02x} in string"));
            }
            if b == b'\\' {
                self.parse_escape(&mut raw)?;
            } else {
                raw.push(b);
            }
        }
    }

    fn parse_escape(&mut self, out: &mut Vec<u8>) -> Result<(), String> {
        let esc = self.next()?;
        if let Some(b) = simple_escape_byte(esc) {
            out.push(b);
            return Ok(());
        }
        if esc == b'u' {
            return self.parse_unicode_escape(out);
        }
        Err(format!("invalid string escape \\x{esc:02x}"))
    }

    fn parse_unicode_escape(&mut self, out: &mut Vec<u8>) -> Result<(), String> {
        let code = self.parse_hex4()?;
        let ch = if (0xD800..=0xDBFF).contains(&code) {
            if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                return Err("unpaired high surrogate in JSON string".to_string());
            }
            self.pos += 2;
            let low = self.parse_hex4()?;
            if !(0xDC00..=0xDFFF).contains(&low) {
                return Err("invalid low surrogate in JSON string".to_string());
            }
            let combined = 0x10000 + (((u32::from(code) - 0xD800) << 10) | (u32::from(low) - 0xDC00));
            char::from_u32(combined).ok_or_else(|| "invalid unicode scalar".to_string())?
        } else {
            if (0xDC00..=0xDFFF).contains(&code) {
                return Err("unpaired low surrogate in JSON string".to_string());
            }
            char::from_u32(u32::from(code)).ok_or_else(|| "invalid unicode scalar".to_string())?
        };
        let mut buf = [0u8; 4];
        out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
        Ok(())
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        let mut val: u16 = 0;
        for _ in 0..4 {
            let b = self.next()?;
            let digit = match b {
                b'0'..=b'9' => u16::from(b - b'0'),
                b'a'..=b'f' => u16::from(b - b'a' + 10),
                b'A'..=b'F' => u16::from(b - b'A' + 10),
                _ => return Err(format!("invalid hex digit in \\u escape at offset {}", self.pos - 1)),
            };
            val = (val << 4) | digit;
        }
        Ok(val)
    }

    fn parse_number(&mut self) -> Result<JsonValue, String> {
        let start = self.pos;
        let negative = if self.peek() == Some(b'-') {
            self.pos += 1;
            true
        } else {
            false
        };
        self.scan_int_digits()?;
        let is_float = self.scan_frac_and_exp()?;
        let raw = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| "invalid UTF-8 in number".to_string())?;
        if is_float {
            return Ok(JsonValue::RawNumber(raw.to_string()));
        }
        if let Ok(v) = raw.parse::<i64>() {
            return Ok(JsonValue::Int(v));
        }
        if !negative && let Ok(v) = raw.parse::<u64>() {
            return Ok(JsonValue::UInt(v));
        }
        Ok(JsonValue::RawNumber(raw.to_string()))
    }

    fn scan_int_digits(&mut self) -> Result<(), String> {
        match self.next()? {
            b'0' => {
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(format!("leading zero in number at offset {}", self.pos));
                }
            }
            b'1'..=b'9' => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(format!("invalid number at offset {}", self.pos - 1)),
        }
        Ok(())
    }

    fn scan_frac_and_exp(&mut self) -> Result<bool, String> {
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            self.scan_digits_required()?;
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            self.scan_digits_required()?;
        }
        Ok(is_float)
    }

    fn scan_digits_required(&mut self) -> Result<(), String> {
        if !matches!(self.peek(), Some(b'0'..=b'9')) {
            return Err(format!("expected digit in number at offset {}", self.pos));
        }
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        Ok(())
    }
}

fn insert_object_pair(pairs: &mut Vec<(String, JsonValue)>, key: String, val: JsonValue) {
    if let Some((_, slot)) = pairs.iter_mut().find(|(k, _)| k == &key) {
        *slot = val;
    } else {
        pairs.push((key, val));
    }
}

fn simple_escape_byte(esc: u8) -> Option<u8> {
    match esc {
        b'"' | b'\\' | b'/' => Some(esc),
        b'b' => Some(0x08),
        b'f' => Some(0x0c),
        b'n' => Some(b'\n'),
        b'r' => Some(b'\r'),
        b't' => Some(b'\t'),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_and_roundtrip_types() {
        let raw = br#"{"null":null,"bool":[true,false],"neg":-32600,"big":18446744073709551615,"flt":1.25e-3,"str":"a\"b\\c\n\t\b\f\r\u0041\uD83D\uDE00","dup":1,"dup":2}"#;
        let v = parse_json(raw).unwrap();
        assert!(v["null"].is_null());
        assert!(v["missing"].is_null());
        assert_eq!(v["bool"][0], true);
        assert_eq!(v["bool"][1], false);
        assert_eq!(v["neg"], -32600);
        assert_eq!(v["big"].as_u64(), Some(u64::MAX));
        assert_eq!(v["big"].as_i64(), None);
        assert_eq!(v["flt"], JsonValue::RawNumber("1.25e-3".to_string()));
        assert_eq!(v["str"], "a\"b\\c\n\t\x08\x0c\rA😀");
        assert_eq!(v["dup"], 2);

        let serialized = v.to_json_string();
        let reparsed = parse_json(serialized.as_bytes()).unwrap();
        assert_eq!(reparsed["str"], v["str"]);
        assert_eq!(reparsed["neg"], -32600);
        assert_eq!(reparsed["big"].as_u64(), Some(u64::MAX));
        assert_eq!(reparsed["flt"], JsonValue::RawNumber("1.25e-3".to_string()));
    }

    #[test]
    fn test_escape_control_chars_and_raw() {
        let v = JsonValue::object(vec![
            ("ctrl", JsonValue::Str("\x01\x1f".to_string())),
            ("raw", JsonValue::Raw("[1,2]".to_string())),
        ]);
        let s = v.to_json_string();
        assert!(s.contains(r"\u0001\u001f"));
        assert!(s.contains(r#""raw":[1,2]"#));
        let reparsed = parse_json(s.as_bytes()).unwrap();
        assert_eq!(reparsed["ctrl"], "\x01\x1f");
        assert_eq!(reparsed["raw"][1], 2);
    }

    #[test]
    fn test_obj_field_extractors() {
        let obj = parse_json(br#"{"s":"ok","n":42,"neg":-5,"nul":null}"#).unwrap();
        assert_eq!(obj_req_str(&obj, "s").unwrap(), "ok");
        assert!(obj_req_str(&obj, "missing").is_err());
        assert!(obj_req_str(&obj, "n").is_err());

        assert_eq!(obj_opt_str(&obj, "s").unwrap().as_deref(), Some("ok"));
        assert_eq!(obj_opt_str(&obj, "missing").unwrap(), None);
        assert_eq!(obj_opt_str(&obj, "nul").unwrap(), None);
        assert!(obj_opt_str(&obj, "n").is_err());

        assert_eq!(obj_opt_i64(&obj, "neg").unwrap(), Some(-5));
        assert_eq!(obj_opt_i64(&obj, "nul").unwrap(), None);
        assert!(obj_opt_i64(&obj, "s").is_err());

        assert_eq!(obj_opt_usize(&obj, "n").unwrap(), Some(42));
        assert!(obj_opt_usize(&obj, "neg").is_err());
        assert!(obj_opt_usize(&obj, "s").is_err());
    }

    #[test]
    fn test_malformed_json_errors() {
        for bad in [
            &b""[..],
            b"{bad}",
            b"[1,]",
            b"{\"a\":1,}",
            b"01",
            b"-",
            b"1.",
            b"1e+",
            b"\"unterminated",
            b"\"\n\"",
            b"\"\\q\"",
            b"\"\\u123\"",
            b"\"\\uD800\"",
            b"\"\\uDC00\"",
            b"\"\\uD800\\u0041\"",
            b"true false",
            b"nul",
        ] {
            assert!(parse_json(bad).is_err(), "expected error for {:?}", String::from_utf8_lossy(bad));
        }
        let deep = "[".repeat(MAX_DEPTH + 2) + &"]".repeat(MAX_DEPTH + 2);
        assert!(parse_json(deep.as_bytes()).is_err());
    }
}
