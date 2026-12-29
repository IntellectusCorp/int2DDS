pub mod ast;
pub mod grammar;
pub mod lexer;

use ast::Definition;
use grammar::ParseError;
use lexer::LexError;

#[derive(Debug)]
pub enum IdlParseError {
    Lex(LexError),
    Parse(ParseError),
}

impl std::fmt::Display for IdlParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IdlParseError::Lex(e) => write!(f, "lex error: {}", e),
            IdlParseError::Parse(e) => write!(f, "parse error: {}", e),
        }
    }
}

/// Parser switches that do not change the IDL grammar.
#[derive(Debug, Clone, Default)]
pub struct ParseOptions {
    /// Keep the `@name(...)` marker lines leading each struct and struct member in the AST.
    pub preserve_comments: bool,
}

/// Parse IDL source text into AST definitions, dropping comments.
pub fn parse_idl(source: &str) -> Result<Vec<Definition>, IdlParseError> {
    parse_idl_with(source, &ParseOptions::default())
}

/// Parse IDL source text into AST definitions with [`ParseOptions`].
pub fn parse_idl_with(source: &str, opts: &ParseOptions) -> Result<Vec<Definition>, IdlParseError> {
    let tokens = lexer::tokenize(source).map_err(IdlParseError::Lex)?;
    let mut parser = grammar::Parser::with_options(tokens, opts);
    parser.parse().map_err(IdlParseError::Parse)
}
