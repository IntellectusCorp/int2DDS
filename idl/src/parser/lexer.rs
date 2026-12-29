//! IDL lexer / tokenizer.

#[derive(Debug, Clone, PartialEq)]
pub enum Token {
    // Keywords
    Struct,
    Enum,
    Module,
    Typedef,
    Sequence,
    StringKw,
    WStringKw,
    WCharKw,
    Boolean,
    Octet,
    Char,
    Short,
    Long,
    Float,
    Double,
    Unsigned,
    True,
    False,
    Map,
    Bitmask,
    Bitset,
    Bitfield,
    Union,
    Switch,
    Case,
    Default,
    Interface,
    In,
    Out,
    Inout,
    Void,
    Raises,
    Attribute,
    Readonly,
    Exception,
    Const,

    // Literals
    IntLiteral(i64),
    FloatLiteral(f64),
    StringLiteral(String),

    // Identifier
    Ident(String),

    // Punctuation
    At,
    LeftBrace,
    RightBrace,
    LeftParen,
    RightParen,
    LeftAngle,
    RightAngle,
    LeftBracket,
    RightBracket,
    Semicolon,
    Comma,
    Colon,
    ColonColon,
    Equals,

    Eof,
}

#[derive(Debug, Clone)]
pub struct SpannedToken {
    pub token: Token,
    pub line: usize,
    pub col: usize,
    /// Comment lines that lead this token on their own lines, with no blank line
    /// between them and it. Trailing comments and comments before a blank line are dropped.
    pub leading_comments: Vec<String>,
}

/// Body of a `//` comment: the delimiter, one optional `/` (`///`) and one leading space removed.
fn line_comment_body(text: &str) -> String {
    let body = text.strip_prefix("//").unwrap_or(text);
    let body = body.strip_prefix('/').unwrap_or(body);
    body.strip_prefix(' ').unwrap_or(body).trim_end().to_string()
}

/// Lines of a `/* */` comment body: a leading `*` per line removed, outer empty lines dropped.
fn block_comment_lines(body: &str) -> Vec<String> {
    let body = body.strip_prefix('*').unwrap_or(body);
    let mut lines: Vec<String> = body
        .split('\n')
        .enumerate()
        .map(|(i, raw)| {
            let l = if i == 0 { raw } else { raw.trim_start() };
            let l = l.strip_prefix('*').unwrap_or(l);
            l.strip_prefix(' ').unwrap_or(l).trim_end().to_string()
        })
        .collect();
    while lines.first().is_some_and(|l| l.is_empty()) {
        lines.remove(0);
    }
    while lines.last().is_some_and(|l| l.is_empty()) {
        lines.pop();
    }
    lines
}

#[derive(Debug)]
pub struct LexError {
    pub line: usize,
    pub col: usize,
    pub message: String,
}

impl std::fmt::Display for LexError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}: {}", self.line, self.col, self.message)
    }
}

pub fn tokenize(source: &str) -> Result<Vec<SpannedToken>, LexError> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = source.chars().collect();
    let len = chars.len();
    let mut pos = 0;
    let mut line = 1;
    let mut col = 1;
    // Leading-comment attachment state: comments collect in `pending` until the next token
    // takes them; a blank line or a `#` directive line clears them.
    let mut pending: Vec<String> = Vec::new();
    let mut last_content_line = 0usize;
    let mut last_token_line = 0usize;

    while pos < len {
        // Skip whitespace
        if chars[pos].is_whitespace() {
            if chars[pos] == '\n' {
                line += 1;
                col = 1;
            } else {
                col += 1;
            }
            pos += 1;
            continue;
        }

        // Line comments produce no token; their text is kept as a leading comment.
        if pos + 1 < len && chars[pos] == '/' && chars[pos + 1] == '/' {
            let start = pos;
            pos += 2;
            col += 2;
            while pos < len && chars[pos] != '\n' {
                pos += 1;
            }
            if line > last_content_line + 1 {
                pending.clear();
            }
            if line != last_token_line {
                pending.push(line_comment_body(&chars[start..pos].iter().collect::<String>()));
            }
            last_content_line = line;
            continue;
        }

        // Block comments (nesting allowed) produce no token; their text is kept as a
        // leading comment.
        if pos + 1 < len && chars[pos] == '/' && chars[pos + 1] == '*' {
            let start_line = line;
            let start_col = col;
            pos += 2;
            col += 2;
            let body_start = pos;
            let mut depth = 1;
            while pos < len && depth > 0 {
                if pos + 1 < len && chars[pos] == '/' && chars[pos + 1] == '*' {
                    depth += 1;
                    pos += 2;
                    col += 2;
                } else if pos + 1 < len && chars[pos] == '*' && chars[pos + 1] == '/' {
                    depth -= 1;
                    pos += 2;
                    col += 2;
                } else {
                    if chars[pos] == '\n' {
                        line += 1;
                        col = 1;
                    } else {
                        col += 1;
                    }
                    pos += 1;
                }
            }
            if depth > 0 {
                return Err(LexError {
                    line: start_line,
                    col: start_col,
                    message: "unterminated block comment".to_string(),
                });
            }
            if start_line > last_content_line + 1 {
                pending.clear();
            }
            if start_line != last_token_line {
                let body: String = chars[body_start..pos - 2].iter().collect();
                pending.extend(block_comment_lines(&body));
            }
            last_content_line = line;
            continue;
        }

        // Preprocessor directives (#include, #pragma, etc.) produce no token and cut
        // comment attachment across them.
        if chars[pos] == '#' {
            while pos < len && chars[pos] != '\n' {
                pos += 1;
            }
            pending.clear();
            last_content_line = line;
            continue;
        }

        let tok_line = line;
        let tok_col = col;
        if tok_line > last_content_line + 1 {
            pending.clear();
        }
        let leading = std::mem::take(&mut pending);
        last_content_line = tok_line;
        last_token_line = tok_line;

        // String literal
        if chars[pos] == '"' {
            pos += 1;
            col += 1;
            let mut s = String::new();
            while pos < len && chars[pos] != '"' {
                if chars[pos] == '\\' && pos + 1 < len {
                    pos += 1;
                    col += 1;
                    match chars[pos] {
                        'n' => s.push('\n'),
                        't' => s.push('\t'),
                        '\\' => s.push('\\'),
                        '"' => s.push('"'),
                        _ => s.push(chars[pos]),
                    }
                } else {
                    s.push(chars[pos]);
                }
                pos += 1;
                col += 1;
            }
            if pos >= len {
                return Err(LexError {
                    line: tok_line,
                    col: tok_col,
                    message: "unterminated string literal".to_string(),
                });
            }
            pos += 1; // skip closing "
            col += 1;
            tokens.push(SpannedToken {
                token: Token::StringLiteral(s),
                line: tok_line,
                col: tok_col,
                leading_comments: leading,
            });
            continue;
        }

        // Number literal
        if chars[pos].is_ascii_digit()
            || (chars[pos] == '-' && pos + 1 < len && chars[pos + 1].is_ascii_digit())
        {
            let mut num_str = String::new();
            if chars[pos] == '-' {
                num_str.push('-');
                pos += 1;
                col += 1;
            }

            // Hex prefix
            if pos + 1 < len
                && chars[pos] == '0'
                && (chars[pos + 1] == 'x' || chars[pos + 1] == 'X')
            {
                num_str.push('0');
                num_str.push('x');
                pos += 2;
                col += 2;
                while pos < len && chars[pos].is_ascii_hexdigit() {
                    num_str.push(chars[pos]);
                    pos += 1;
                    col += 1;
                }
                let val = i64::from_str_radix(&num_str[2..], 16).map_err(|_| LexError {
                    line: tok_line,
                    col: tok_col,
                    message: format!("invalid hex literal: {}", num_str),
                })?;
                tokens.push(SpannedToken {
                    token: Token::IntLiteral(val),
                    line: tok_line,
                    col: tok_col,
                    leading_comments: leading,
                });
                continue;
            }

            let mut is_float = false;
            while pos < len && chars[pos].is_ascii_digit() {
                num_str.push(chars[pos]);
                pos += 1;
                col += 1;
            }
            if pos < len && chars[pos] == '.' {
                is_float = true;
                num_str.push('.');
                pos += 1;
                col += 1;
                while pos < len && chars[pos].is_ascii_digit() {
                    num_str.push(chars[pos]);
                    pos += 1;
                    col += 1;
                }
            }
            if pos < len && (chars[pos] == 'e' || chars[pos] == 'E') {
                is_float = true;
                num_str.push('e');
                pos += 1;
                col += 1;
                if pos < len && (chars[pos] == '+' || chars[pos] == '-') {
                    num_str.push(chars[pos]);
                    pos += 1;
                    col += 1;
                }
                while pos < len && chars[pos].is_ascii_digit() {
                    num_str.push(chars[pos]);
                    pos += 1;
                    col += 1;
                }
            }

            if is_float {
                let val: f64 = num_str.parse().map_err(|_| LexError {
                    line: tok_line,
                    col: tok_col,
                    message: format!("invalid float literal: {}", num_str),
                })?;
                tokens.push(SpannedToken {
                    token: Token::FloatLiteral(val),
                    line: tok_line,
                    col: tok_col,
                    leading_comments: leading,
                });
            } else {
                let val: i64 = num_str.parse().map_err(|_| LexError {
                    line: tok_line,
                    col: tok_col,
                    message: format!("invalid integer literal: {}", num_str),
                })?;
                tokens.push(SpannedToken {
                    token: Token::IntLiteral(val),
                    line: tok_line,
                    col: tok_col,
                    leading_comments: leading,
                });
            }
            continue;
        }

        // Identifier or keyword
        if chars[pos].is_ascii_alphabetic() || chars[pos] == '_' {
            let mut ident = String::new();
            while pos < len && (chars[pos].is_ascii_alphanumeric() || chars[pos] == '_') {
                ident.push(chars[pos]);
                pos += 1;
                col += 1;
            }

            // OMG IDL4 escaped identifier: _keyword → Ident("keyword")
            // A leading underscore followed by an IDL reserved keyword
            // allows the keyword to be used as a plain identifier.
            if ident.starts_with('_') && ident.len() > 1 {
                let stripped = &ident[1..];
                let is_escaped_keyword = matches!(
                    stripped,
                    "struct"
                        | "enum"
                        | "module"
                        | "typedef"
                        | "sequence"
                        | "string"
                        | "wstring"
                        | "boolean"
                        | "octet"
                        | "uint8"
                        | "int8"
                        | "char"
                        | "wchar"
                        | "short"
                        | "long"
                        | "float"
                        | "double"
                        | "unsigned"
                        | "TRUE"
                        | "true"
                        | "FALSE"
                        | "false"
                        | "map"
                        | "bitmask"
                        | "bitset"
                        | "bitfield"
                        | "union"
                        | "switch"
                        | "case"
                        | "default"
                        | "interface"
                        | "in"
                        | "out"
                        | "inout"
                        | "void"
                        | "raises"
                        | "attribute"
                        | "readonly"
                        | "exception"
                        | "const"
                );
                if is_escaped_keyword {
                    tokens.push(SpannedToken {
                        token: Token::Ident(stripped.to_string()),
                        line: tok_line,
                        col: tok_col,
                        leading_comments: leading,
                    });
                    continue;
                }
            }

            let token = match ident.as_str() {
                "struct" => Token::Struct,
                "enum" => Token::Enum,
                "module" => Token::Module,
                "typedef" => Token::Typedef,
                "sequence" => Token::Sequence,
                "string" => Token::StringKw,
                "wstring" => Token::WStringKw,
                "boolean" => Token::Boolean,
                "octet" => Token::Octet,
                // int8/uint8 are integer aliases distinct from octet: octet is TK_BYTE while
                // int8/uint8 are TK_INT8/TK_UINT8. Emit them as named types so the resolver
                // maps them to I8/UInt8 (octet -> uint8 collapse would break XTypes matching).
                "uint8" => Token::Ident("uint8".to_string()),
                "int8" => Token::Ident("int8".to_string()),
                "char" => Token::Char,
                "wchar" => Token::WCharKw,
                "short" => Token::Short,
                "long" => Token::Long,
                "float" => Token::Float,
                "double" => Token::Double,
                "unsigned" => Token::Unsigned,
                "TRUE" | "true" => Token::True,
                "FALSE" | "false" => Token::False,
                "map" => Token::Map,
                "bitmask" => Token::Bitmask,
                "bitset" => Token::Bitset,
                "bitfield" => Token::Bitfield,
                "union" => Token::Union,
                "switch" => Token::Switch,
                "case" => Token::Case,
                "default" => Token::Default,
                "interface" => Token::Interface,
                "in" => Token::In,
                "out" => Token::Out,
                "inout" => Token::Inout,
                "void" => Token::Void,
                "raises" => Token::Raises,
                "attribute" => Token::Attribute,
                "readonly" => Token::Readonly,
                "exception" => Token::Exception,
                "const" => Token::Const,
                _ => Token::Ident(ident),
            };

            tokens.push(SpannedToken {
                token,
                line: tok_line,
                col: tok_col,
                leading_comments: leading,
            });
            continue;
        }

        // Single/double character tokens
        let token = match chars[pos] {
            '@' => {
                pos += 1;
                col += 1;
                Token::At
            }
            '{' => {
                pos += 1;
                col += 1;
                Token::LeftBrace
            }
            '}' => {
                pos += 1;
                col += 1;
                Token::RightBrace
            }
            '(' => {
                pos += 1;
                col += 1;
                Token::LeftParen
            }
            ')' => {
                pos += 1;
                col += 1;
                Token::RightParen
            }
            '<' => {
                pos += 1;
                col += 1;
                Token::LeftAngle
            }
            '>' => {
                pos += 1;
                col += 1;
                Token::RightAngle
            }
            '[' => {
                pos += 1;
                col += 1;
                Token::LeftBracket
            }
            ']' => {
                pos += 1;
                col += 1;
                Token::RightBracket
            }
            ';' => {
                pos += 1;
                col += 1;
                Token::Semicolon
            }
            ',' => {
                pos += 1;
                col += 1;
                Token::Comma
            }
            '=' => {
                pos += 1;
                col += 1;
                Token::Equals
            }
            ':' if pos + 1 < len && chars[pos + 1] == ':' => {
                pos += 2;
                col += 2;
                Token::ColonColon
            }
            ':' => {
                pos += 1;
                col += 1;
                Token::Colon
            }
            ch => {
                return Err(LexError {
                    line: tok_line,
                    col: tok_col,
                    message: format!("unexpected character: '{}'", ch),
                });
            }
        };

        tokens.push(SpannedToken {
            token,
            line: tok_line,
            col: tok_col,
            leading_comments: leading,
        });
    }

    tokens.push(SpannedToken { token: Token::Eof, line, col, leading_comments: Vec::new() });
    Ok(tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_struct() {
        let tokens = tokenize("struct Foo { long x; };").unwrap();
        assert!(matches!(tokens[0].token, Token::Struct));
        assert!(matches!(&tokens[1].token, Token::Ident(n) if n == "Foo"));
        assert!(matches!(tokens[2].token, Token::LeftBrace));
        assert!(matches!(tokens[3].token, Token::Long));
        assert!(matches!(&tokens[4].token, Token::Ident(n) if n == "x"));
        assert!(matches!(tokens[5].token, Token::Semicolon));
        assert!(matches!(tokens[6].token, Token::RightBrace));
        assert!(matches!(tokens[7].token, Token::Semicolon));
    }

    #[test]
    fn test_annotation() {
        let tokens = tokenize("@key @extensibility(APPENDABLE)").unwrap();
        assert!(matches!(tokens[0].token, Token::At));
        assert!(matches!(&tokens[1].token, Token::Ident(n) if n == "key"));
        assert!(matches!(tokens[2].token, Token::At));
        assert!(matches!(&tokens[3].token, Token::Ident(n) if n == "extensibility"));
        assert!(matches!(tokens[4].token, Token::LeftParen));
        assert!(matches!(&tokens[5].token, Token::Ident(n) if n == "APPENDABLE"));
        assert!(matches!(tokens[6].token, Token::RightParen));
    }

    #[test]
    fn test_sequence_type() {
        let tokens = tokenize("sequence<long, 10>").unwrap();
        assert!(matches!(tokens[0].token, Token::Sequence));
        assert!(matches!(tokens[1].token, Token::LeftAngle));
        assert!(matches!(tokens[2].token, Token::Long));
        assert!(matches!(tokens[3].token, Token::Comma));
        assert!(matches!(tokens[4].token, Token::IntLiteral(10)));
        assert!(matches!(tokens[5].token, Token::RightAngle));
    }

    #[test]
    fn test_comments() {
        let tokens = tokenize("// line comment\nstruct /* block */ Foo {};").unwrap();
        assert!(matches!(tokens[0].token, Token::Struct));
        assert!(matches!(&tokens[1].token, Token::Ident(n) if n == "Foo"));
    }

    #[test]
    fn test_wstring_wchar() {
        let tokens = tokenize("wstring<128> wchar").unwrap();
        assert!(matches!(tokens[0].token, Token::WStringKw));
        assert!(matches!(tokens[1].token, Token::LeftAngle));
        assert!(matches!(tokens[2].token, Token::IntLiteral(128)));
        assert!(matches!(tokens[3].token, Token::RightAngle));
        assert!(matches!(tokens[4].token, Token::WCharKw));
    }

    #[test]
    fn test_colon() {
        let tokens = tokenize("struct Derived : Base {};").unwrap();
        assert!(matches!(tokens[0].token, Token::Struct));
        assert!(matches!(&tokens[1].token, Token::Ident(n) if n == "Derived"));
        assert!(matches!(tokens[2].token, Token::Colon));
        assert!(matches!(&tokens[3].token, Token::Ident(n) if n == "Base"));
    }

    #[test]
    fn test_new_keywords() {
        let tokens = tokenize("map bitmask bitset bitfield union switch case default").unwrap();
        assert!(matches!(tokens[0].token, Token::Map));
        assert!(matches!(tokens[1].token, Token::Bitmask));
        assert!(matches!(tokens[2].token, Token::Bitset));
        assert!(matches!(tokens[3].token, Token::Bitfield));
        assert!(matches!(tokens[4].token, Token::Union));
        assert!(matches!(tokens[5].token, Token::Switch));
        assert!(matches!(tokens[6].token, Token::Case));
        assert!(matches!(tokens[7].token, Token::Default));
    }

    #[test]
    fn test_escaped_keyword_becomes_ident() {
        // _keyword should produce Token::Ident("keyword")
        let tokens = tokenize("_boolean _struct _enum _sequence _const").unwrap();
        assert!(matches!(&tokens[0].token, Token::Ident(n) if n == "boolean"));
        assert!(matches!(&tokens[1].token, Token::Ident(n) if n == "struct"));
        assert!(matches!(&tokens[2].token, Token::Ident(n) if n == "enum"));
        assert!(matches!(&tokens[3].token, Token::Ident(n) if n == "sequence"));
        assert!(matches!(&tokens[4].token, Token::Ident(n) if n == "const"));
    }

    #[test]
    fn test_escaped_keyword_all_types() {
        // Verify various categories of IDL keywords can be escaped
        let tokens = tokenize("_switch _case _default _union _void _in _out _inout").unwrap();
        assert!(matches!(&tokens[0].token, Token::Ident(n) if n == "switch"));
        assert!(matches!(&tokens[1].token, Token::Ident(n) if n == "case"));
        assert!(matches!(&tokens[2].token, Token::Ident(n) if n == "default"));
        assert!(matches!(&tokens[3].token, Token::Ident(n) if n == "union"));
        assert!(matches!(&tokens[4].token, Token::Ident(n) if n == "void"));
        assert!(matches!(&tokens[5].token, Token::Ident(n) if n == "in"));
        assert!(matches!(&tokens[6].token, Token::Ident(n) if n == "out"));
        assert!(matches!(&tokens[7].token, Token::Ident(n) if n == "inout"));
    }

    #[test]
    fn test_non_keyword_underscore_prefix_unchanged() {
        // _my_field is NOT a keyword escape, should stay as "_my_field"
        let tokens = tokenize("_my_field _foo _bar123").unwrap();
        assert!(matches!(&tokens[0].token, Token::Ident(n) if n == "_my_field"));
        assert!(matches!(&tokens[1].token, Token::Ident(n) if n == "_foo"));
        assert!(matches!(&tokens[2].token, Token::Ident(n) if n == "_bar123"));
    }

    #[test]
    fn test_double_underscore_not_escaped() {
        // __struct should NOT be treated as escape, stays as "__struct"
        let tokens = tokenize("__struct __boolean").unwrap();
        assert!(matches!(&tokens[0].token, Token::Ident(n) if n == "__struct"));
        assert!(matches!(&tokens[1].token, Token::Ident(n) if n == "__boolean"));
    }
}
