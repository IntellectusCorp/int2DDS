//! Marker lines inside preserved IDL comments: `@name(key=value, ...)`.
//!
//! The generators copy such lines like any other comment; this module only splits one line
//! into its name and arguments for tools that read `comments` off the resolved model.

use std::fmt;
use std::time::Duration;

/// One `@name(key=value, ...)` comment line.
#[derive(Debug, Clone, PartialEq)]
pub struct Marker {
    pub name: String,
    pub args: Vec<(String, MarkerValue)>,
}

/// A marker argument value.
#[derive(Debug, Clone, PartialEq)]
pub enum MarkerValue {
    /// Decimal or `0x` hexadecimal integer.
    Int(i64),
    Float(f64),
    /// Bare word such as `true` or `input_register`.
    Ident(String),
    /// Double-quoted string with `\"` and `\\` escapes.
    Str(String),
    /// Integer followed by `ms` or `s`.
    Duration(Duration),
}

/// A line that starts like a marker but whose argument list is malformed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkerError {
    /// 1-based character column in the line.
    pub col: usize,
    pub message: String,
}

impl fmt::Display for MarkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "col {}: {}", self.col, self.message)
    }
}

impl std::error::Error for MarkerError {}

/// Split `line` when it is a marker line. Returns `Ok(None)` for any other comment line and
/// `Err` when the line starts with `@name(` but the rest is not a well-formed argument list.
pub fn parse_marker(line: &str) -> Result<Option<Marker>, MarkerError> {
    let trimmed = line.trim();
    let Some(rest) = trimmed.strip_prefix('@') else { return Ok(None) };
    let name_len = ident_len(rest);
    if name_len == 0 || !rest[name_len..].starts_with('(') {
        return Ok(None);
    }
    let name = rest[..name_len].to_string();
    let mut p = Cursor { line, s: trimmed, pos: 1 + name_len + 1 };
    let mut args = Vec::new();
    p.skip_ws();
    if !p.eat(')') {
        loop {
            p.skip_ws();
            let key = p.ident().ok_or_else(|| p.error("expected argument name"))?;
            p.skip_ws();
            if !p.eat('=') {
                return Err(p.error("expected '='"));
            }
            p.skip_ws();
            let value = p.value()?;
            args.push((key, value));
            p.skip_ws();
            if p.eat(',') {
                continue;
            }
            if p.eat(')') {
                break;
            }
            return Err(p.error("expected ',' or ')'"));
        }
    }
    p.skip_ws();
    if !p.at_end() {
        return Err(p.error("unexpected text after ')'"));
    }
    Ok(Some(Marker { name, args }))
}

fn ident_len(s: &str) -> usize {
    let mut len = 0;
    for (i, c) in s.char_indices() {
        let ok = if i == 0 {
            c.is_ascii_alphabetic() || c == '_'
        } else {
            c.is_ascii_alphanumeric() || c == '_'
        };
        if !ok {
            break;
        }
        len = i + c.len_utf8();
    }
    len
}

struct Cursor<'a> {
    line: &'a str,
    s: &'a str,
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn peek(&self) -> Option<char> {
        self.s[self.pos..].chars().next()
    }

    fn at_end(&self) -> bool {
        self.pos >= self.s.len()
    }

    fn skip_ws(&mut self) {
        while let Some(c) = self.peek().filter(|c| c.is_whitespace()) {
            self.pos += c.len_utf8();
        }
    }

    fn eat(&mut self, c: char) -> bool {
        if self.peek() == Some(c) {
            self.pos += c.len_utf8();
            true
        } else {
            false
        }
    }

    fn ident(&mut self) -> Option<String> {
        let len = ident_len(&self.s[self.pos..]);
        if len == 0 {
            return None;
        }
        let id = self.s[self.pos..self.pos + len].to_string();
        self.pos += len;
        Some(id)
    }

    fn error(&self, message: &str) -> MarkerError {
        let offset = self.line.find(self.s).unwrap_or(0) + self.pos;
        MarkerError { col: self.line[..offset].chars().count() + 1, message: message.to_string() }
    }

    fn value(&mut self) -> Result<MarkerValue, MarkerError> {
        match self.peek() {
            Some('"') => self.string(),
            Some(c) if c.is_ascii_alphabetic() || c == '_' => {
                Ok(MarkerValue::Ident(self.ident().unwrap()))
            }
            Some(c) if c.is_ascii_digit() || c == '-' || c == '+' => self.number(),
            _ => Err(self.error("expected a value")),
        }
    }

    fn string(&mut self) -> Result<MarkerValue, MarkerError> {
        let start = self.pos;
        self.pos += 1;
        let mut out = String::new();
        loop {
            match self.peek() {
                None => {
                    self.pos = start;
                    return Err(self.error("unterminated string"));
                }
                Some('"') => {
                    self.pos += 1;
                    return Ok(MarkerValue::Str(out));
                }
                Some('\\') => {
                    self.pos += 1;
                    match self.peek() {
                        Some(c @ ('"' | '\\')) => {
                            out.push(c);
                            self.pos += 1;
                        }
                        _ => return Err(self.error("unknown escape")),
                    }
                }
                Some(c) => {
                    out.push(c);
                    self.pos += c.len_utf8();
                }
            }
        }
    }

    fn number(&mut self) -> Result<MarkerValue, MarkerError> {
        let start = self.pos;
        while self
            .peek()
            .is_some_and(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '+' | '-' | '_'))
        {
            self.pos += 1;
        }
        let text = &self.s[start..self.pos];
        let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
        let all_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        let duration =
            [("ms", Duration::from_millis as fn(u64) -> Duration), ("s", Duration::from_secs)]
                .into_iter()
                .find_map(|(suffix, per_unit)| {
                    let n = text.strip_suffix(suffix).filter(|n| all_digits(n))?;
                    Some(n.parse().ok().map(|v| MarkerValue::Duration(per_unit(v))))
                });
        let value = if let Some(duration) = duration {
            duration
        } else if let Some(hex) =
            unsigned.strip_prefix("0x").or_else(|| unsigned.strip_prefix("0X"))
        {
            let sign = if text.starts_with('-') { "-" } else { "" };
            hex.bytes()
                .all(|b| b.is_ascii_hexdigit())
                .then(|| i64::from_str_radix(&format!("{sign}{hex}"), 16).ok())
                .flatten()
                .map(MarkerValue::Int)
        } else if all_digits(unsigned) {
            text.parse().ok().map(MarkerValue::Int)
        } else {
            text.parse().ok().map(MarkerValue::Float)
        };
        value.ok_or_else(|| {
            self.pos = start;
            self.error("invalid value")
        })
    }
}
