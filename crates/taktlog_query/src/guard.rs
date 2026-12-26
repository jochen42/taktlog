//! A check of the query text before a parser or a planner gets it.
//!
//! The parsers and the planner are recursive. A deep expression overflows the stack, and that ends
//! the process. Thus this check has no recursion. It reads the tokens and calculates limits that
//! are never too low:
//!
//! - the depth: how deep the tree of the expressions can be. The planner merges the expressions of
//!   subqueries, thus the depths of all `SELECT` parts are added.
//! - the parts: how many `SELECT`, `JOIN`, and `UNION` parts the plan has after the planner
//!   replaced each name of a `WITH` part by its content. Without this limit, a short query can
//!   make a plan of any size.

use std::collections::HashMap;

use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Language {
    Sql,
    InfluxQl,
}

#[derive(Debug, Clone, Copy)]
pub struct QueryLimits {
    pub text_bytes: usize,
    pub depth: usize,
    pub parts: usize,
    /// One text in quotes. An operator can make a copy of it for each row of a batch.
    pub literal_bytes: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct TooComplex(pub String);

impl std::fmt::Display for TooComplex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TooComplex {}

/// Checks a query. Each interface must call this before it parses the text.
pub fn check(language: Language, query: &str, limits: &QueryLimits) -> Result<(), TooComplex> {
    if query.len() > limits.text_bytes {
        return Err(TooComplex(format!(
            "the query has {} bytes, and the limit is {}",
            query.len(),
            limits.text_bytes
        )));
    }
    let tokens = match language {
        Language::Sql => sql_tokens(query)?,
        Language::InfluxQl => influxql_tokens(query)?,
    };
    let (tokens, literal) = tokens;
    if literal > limits.literal_bytes {
        return Err(TooComplex(format!(
            "the query has a text of {literal} bytes in quotes, and the limit is {}",
            limits.literal_bytes
        )));
    }
    let (depth, parts) = measure(&tokens);
    for (name, value, limit) in [
        ("nested expressions", depth, limits.depth),
        ("SELECT, JOIN, and UNION parts", parts, limits.parts),
    ] {
        if value > limit {
            return Err(TooComplex(format!(
                "the query has up to {value} {name}, and the limit is {limit}"
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq)]
enum Part {
    Open,
    Close,
    Comma,
    Or,
    And,
    Operator,
    /// `UNION`, `JOIN`, and similar.
    Combine,
    Select,
    From,
    /// The start of a different part of the statement.
    Clause,
    With,
    As,
    /// A name, in small letters.
    Name(String),
    Other,
}

/// The part for a word without quotes.
fn keyword(word: &str) -> Part {
    match word.to_ascii_uppercase().as_str() {
        "OR" | "XOR" => Part::Or,
        "AND" => Part::And,
        "NOT" | "IS" | "IN" | "LIKE" | "ILIKE" | "SIMILAR" | "RLIKE" | "REGEXP" | "BETWEEN"
        | "DIV" | "AT" | "COLLATE" | "INTERVAL" | "EXISTS" | "ANY" | "ALL" | "OVERLAPS" => {
            Part::Operator
        }
        "UNION" | "INTERSECT" | "EXCEPT" | "MINUS" | "JOIN" | "APPLY" => Part::Combine,
        "SELECT" => Part::Select,
        "FROM" => Part::From,
        "WHERE" | "GROUP" | "BY" | "HAVING" | "ORDER" | "LIMIT" | "OFFSET" | "ON" | "USING"
        | "QUALIFY" | "WINDOW" | "VALUES" | "WHEN" | "THEN" | "ELSE" | "SLIMIT" | "SOFFSET" => {
            Part::Clause
        }
        "CASE" => Part::Open,
        "END" => Part::Close,
        "WITH" => Part::With,
        "AS" => Part::As,
        "RECURSIVE" | "MATERIALIZED" => Part::Other,
        _ => Part::Name(word.to_lowercase()),
    }
}

/// The parts, and the size of the longest text in quotes.
fn sql_tokens(query: &str) -> Result<(Vec<Part>, usize), TooComplex> {
    let tokens = Tokenizer::new(&GenericDialect {}, query)
        .tokenize()
        .map_err(|error| TooComplex(error.to_string()))?;
    let literal = tokens.iter().map(literal).max().unwrap_or(0);
    let parts = tokens.into_iter().filter_map(|token| {
        Some(match token {
            Token::Whitespace(_) | Token::EOF => return None,
            Token::Word(word) if word.quote_style.is_some() => {
                Part::Name(word.value.to_lowercase())
            }
            Token::Word(word) => keyword(&word.value),
            Token::LParen | Token::LBracket | Token::LBrace => Part::Open,
            Token::RParen | Token::RBracket | Token::RBrace => Part::Close,
            Token::Comma => Part::Comma,
            Token::SemiColon => Part::Clause,
            Token::Number(..)
            | Token::Char(_)
            | Token::SingleQuotedString(_)
            | Token::DoubleQuotedString(_)
            | Token::TripleSingleQuotedString(_)
            | Token::TripleDoubleQuotedString(_)
            | Token::DollarQuotedString(_)
            | Token::SingleQuotedByteStringLiteral(_)
            | Token::DoubleQuotedByteStringLiteral(_)
            | Token::TripleSingleQuotedByteStringLiteral(_)
            | Token::TripleDoubleQuotedByteStringLiteral(_)
            | Token::SingleQuotedRawStringLiteral(_)
            | Token::DoubleQuotedRawStringLiteral(_)
            | Token::TripleSingleQuotedRawStringLiteral(_)
            | Token::TripleDoubleQuotedRawStringLiteral(_)
            | Token::NationalStringLiteral(_)
            | Token::EscapedStringLiteral(_)
            | Token::UnicodeStringLiteral(_)
            | Token::HexStringLiteral(_)
            | Token::Placeholder(_)
            | Token::Period => Part::Other,
            // Each other token is an operator. A new one of the library is thus counted.
            _ => Part::Operator,
        })
    });
    Ok((parts.collect(), literal))
}

/// The size of a text in quotes.
fn literal(token: &Token) -> usize {
    match token {
        Token::DollarQuotedString(text) => text.value.len(),
        Token::SingleQuotedString(text)
        | Token::DoubleQuotedString(text)
        | Token::TripleSingleQuotedString(text)
        | Token::TripleDoubleQuotedString(text)
        | Token::SingleQuotedByteStringLiteral(text)
        | Token::DoubleQuotedByteStringLiteral(text)
        | Token::TripleSingleQuotedByteStringLiteral(text)
        | Token::TripleDoubleQuotedByteStringLiteral(text)
        | Token::SingleQuotedRawStringLiteral(text)
        | Token::DoubleQuotedRawStringLiteral(text)
        | Token::TripleSingleQuotedRawStringLiteral(text)
        | Token::TripleDoubleQuotedRawStringLiteral(text)
        | Token::NationalStringLiteral(text)
        | Token::EscapedStringLiteral(text)
        | Token::UnicodeStringLiteral(text)
        | Token::HexStringLiteral(text) => text.len(),
        _ => 0,
    }
}

/// The end of a text in quotes. A backslash protects the next character.
fn quoted(text: &[u8], start: usize) -> Result<usize, TooComplex> {
    let mut at = start + 1;
    while at < text.len() {
        match text[at] {
            b'\\' => at += 2,
            byte if byte == text[start] => return Ok(at + 1),
            _ => at += 1,
        }
    }
    Err(TooComplex(format!(
        "the text that starts at byte {start} has no end"
    )))
}

fn influxql_tokens(query: &str) -> Result<(Vec<Part>, usize), TooComplex> {
    let text = query.as_bytes();
    let mut parts = Vec::new();
    let mut literal = 0;
    let mut at = 0;
    while at < text.len() {
        let rest = &text[at..];
        // After an operand, `/` is a division. At each other place, it starts a regular
        // expression.
        let after_operand = matches!(parts.last(), Some(Part::Name(_) | Part::Close))
            || (parts.last() == Some(&Part::Other) && text[at - 1] != b'.');
        let word = |byte: &u8| byte.is_ascii_alphanumeric() || *byte == b'_' || !byte.is_ascii();
        let (part, next) = match rest[0] {
            byte if byte.is_ascii_whitespace() => {
                at += 1;
                continue;
            }
            b'-' if rest.starts_with(b"--") => {
                at += rest.iter().position(|b| *b == b'\n').unwrap_or(rest.len());
                continue;
            }
            b'/' if rest.starts_with(b"/*") => {
                let end = rest.windows(2).skip(2).position(|w| w == b"*/");
                at += end.map_or(rest.len(), |end| end + 4);
                continue;
            }
            b'\'' => (Part::Other, quoted(text, at)?),
            b'/' if !after_operand => (Part::Other, quoted(text, at)?),
            b'"' => {
                let end = quoted(text, at)?;
                (Part::Name(query[at + 1..end - 1].to_lowercase()), end)
            }
            b'(' | b'[' | b'{' => (Part::Open, at + 1),
            b')' | b']' | b'}' => (Part::Close, at + 1),
            b',' => (Part::Comma, at + 1),
            b';' => (Part::Clause, at + 1),
            b'.' => (Part::Other, at + 1),
            byte if word(&byte) => {
                let length = rest.iter().position(|b| !word(b)).unwrap_or(rest.len());
                let part = if byte.is_ascii_digit() {
                    Part::Other
                } else {
                    keyword(&query[at..at + length])
                };
                (part, at + length)
            }
            _ => {
                let two: &[&[u8]] = &[b"=~", b"!~", b"!=", b"<>", b"<=", b">=", b"::"];
                let length = if two.iter().any(|t| rest.starts_with(t)) {
                    2
                } else {
                    1
                };
                (Part::Operator, at + length)
            }
        };
        if matches!(rest[0], b'\'' | b'/') && next > at + 1 {
            literal = literal.max(next - at - 2);
        }
        parts.push(part);
        at = next;
    }
    Ok((parts, literal))
}

/// One level of parentheses.
#[derive(Default)]
struct Level {
    /// The operators of the expression that is not complete: `OR`, `AND`, and all others.
    count: [usize; 3],
    /// The deepest complete operand below each of them.
    operand: [usize; 3],
    /// The deepest complete expression.
    deepest: usize,
    combined: usize,
    selects: bool,
    from: bool,
    parts: usize,
    /// In a `WITH` list, and the name that this level defines there.
    with: bool,
    name: Option<String>,
}

impl Level {
    /// The depth of the expression, for the operators from `class` on.
    fn depth(&self, class: usize) -> usize {
        (class..3).rev().fold(0, |deepest, class| {
            self.count[class] + self.operand[class].max(deepest)
        })
    }

    fn operator(&mut self, class: usize) {
        self.operand[class] = self.operand[class].max(self.depth(class + 1));
        self.count[class] += 1;
        for lower in class + 1..3 {
            self.count[lower] = 0;
            self.operand[lower] = 0;
        }
    }

    fn end_expression(&mut self) {
        self.deepest = self.deepest.max(self.depth(0));
        self.count = [0; 3];
        self.operand = [0; 3];
    }

    fn total(&mut self) -> usize {
        self.end_expression();
        self.deepest + self.combined + 1
    }
}

/// The depth, and the number of the parts.
fn measure(tokens: &[Part]) -> (usize, usize) {
    let mut levels = vec![Level::default()];
    let mut names: HashMap<String, usize> = HashMap::new();
    // The depth of all SELECT parts that are complete.
    let mut selects = 0_usize;
    let mut before = &Part::Other;
    let close =
        |levels: &mut Vec<Level>, names: &mut HashMap<String, usize>, selects: &mut usize| {
            let mut level = levels.pop().expect("a level is open");
            let depth = level.total();
            let parent = levels.last_mut().expect("the first level stays");
            let depth = if level.selects {
                *selects += depth;
                1
            } else {
                depth
            };
            parent.operand[2] = parent.operand[2].max(depth);
            match level.name {
                // The parts count at each place that uses the name.
                Some(name) => {
                    names.insert(name, level.parts);
                }
                None => parent.parts = parent.parts.saturating_add(level.parts),
            }
        };
    for (index, token) in tokens.iter().enumerate() {
        if token == &Part::Close && levels.len() > 1 {
            close(&mut levels, &mut names, &mut selects);
            before = token;
            continue;
        }
        let level = levels.last_mut().expect("the first level stays");
        match token {
            Part::Open => {
                let name = level.name.clone().filter(|_| {
                    level.with && (before == &Part::As || is_materialized(tokens, index))
                });
                levels.push(Level {
                    name,
                    ..Level::default()
                });
            }
            Part::Close => {}
            Part::Comma => {
                level.end_expression();
                if level.from {
                    level.combined += 1;
                    level.parts = level.parts.saturating_add(1);
                }
            }
            Part::Or => level.operator(0),
            Part::And => level.operator(1),
            Part::Operator => level.operator(2),
            Part::Combine => {
                level.end_expression();
                level.combined += 1;
                level.parts = level.parts.saturating_add(1);
            }
            Part::Select => {
                level.end_expression();
                level.selects = true;
                (level.from, level.with) = (false, false);
                level.parts = level.parts.saturating_add(1);
            }
            Part::From => {
                level.end_expression();
                level.from = true;
            }
            Part::Clause => {
                level.end_expression();
                level.from = false;
            }
            Part::With => level.with = true,
            Part::Name(name) => {
                if level.with {
                    // A definition: the name comes after WITH, RECURSIVE, or a comma. The level
                    // keeps it for the parentheses that follow.
                    level.name = Some(name.clone());
                } else if let Some(parts) = names.get(name) {
                    level.parts = level.parts.saturating_add(*parts);
                }
            }
            Part::As | Part::Other => {}
        }
        before = token;
    }
    while levels.len() > 1 {
        close(&mut levels, &mut names, &mut selects);
    }
    let mut first = levels.pop().expect("the first level stays");
    // The planner also plans a name that the query does not use.
    let largest = names.values().copied().max().unwrap_or(0);
    (first.total() + selects, first.parts.max(largest))
}

/// `AS MATERIALIZED (` and `AS NOT MATERIALIZED (`.
fn is_materialized(tokens: &[Part], open: usize) -> bool {
    let start = open.saturating_sub(3);
    tokens[start..open].contains(&Part::As)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: QueryLimits = QueryLimits {
        text_bytes: 1 << 20,
        depth: 100,
        parts: 100,
        literal_bytes: 1000,
    };

    fn sql(query: &str) -> (usize, usize) {
        measure(&sql_tokens(query).unwrap().0)
    }

    fn influxql(query: &str) -> (usize, usize) {
        measure(&influxql_tokens(query).unwrap().0)
    }

    #[test]
    fn a_flat_query_is_not_deep() {
        assert!(sql("SELECT a, b FROM t WHERE a = 1 AND b = 2").0 < 6);
        let list = (0..50_000).map(|i| i.to_string()).collect::<Vec<_>>();
        assert!(sql(&format!("SELECT a FROM t WHERE a IN ({})", list.join(","))).0 < 6);
        let columns = (0..2000).map(|i| format!("a + {i} AS c{i}"));
        let columns = columns.collect::<Vec<_>>().join(", ");
        assert!(sql(&format!("SELECT {columns} FROM t")).0 < 6);
        let when = "WHEN a = 1 AND b = 2 THEN 3 ".repeat(500);
        assert!(sql(&format!("SELECT CASE {when} ELSE 4 END FROM t")).0 < 8);
        assert!(sql(&format!("SELECT '{}' FROM t", "(+ OR ".repeat(500))).0 < 3);
    }

    #[test]
    fn each_chain_and_each_nesting_counts() {
        let n = 500;
        let chain = |operator: &str| vec!["a"; n + 1].join(operator);
        for expression in [
            chain(" OR "),
            chain(" AND "),
            chain(" + "),
            chain(" || "),
            chain(" -> "),
            format!("a{}", "::int".repeat(n)),
            format!("a{}", " IS NULL".repeat(n)),
            format!("a{}", "[1]".repeat(n)) + &" + 1".repeat(n),
            format!("{}a", "NOT ".repeat(n)),
            format!("{}a", "- ".repeat(n)),
            format!("{}a{}", "(".repeat(n), ")".repeat(n)),
            format!("{}a{}", "abs(".repeat(n), ")".repeat(n)),
            format!("{}a", "abs(".repeat(n)),
            format!(
                "{}a{}",
                "CASE WHEN a THEN ".repeat(n),
                " ELSE b END".repeat(n)
            ),
            (0..n)
                .map(|i| format!("a = {i} AND b > 1 OR "))
                .collect::<String>()
                + "a",
        ] {
            let depth = sql(&format!("SELECT {expression} FROM t")).0;
            assert!((n..=4 * n).contains(&depth), "{depth} {expression:.60}");
            assert!(check(Language::Sql, &format!("SELECT {expression}"), &LIMITS).is_err());
        }
        // The operands of a comparison do not add up along a chain.
        let pairs = vec!["a = 1"; 90].join(" OR ");
        let query = format!("SELECT a FROM t WHERE {pairs}");
        assert_eq!(check(Language::Sql, &query, &LIMITS), Ok(()));
    }

    #[test]
    fn the_depth_of_subqueries_adds_up() {
        let mut query = "SELECT a FROM t".to_string();
        for _ in 0..20 {
            query = format!("SELECT a + 1 + 1 + 1 + 1 AS a FROM ({query})");
        }
        assert!(sql(&query).0 >= 80);
        let unions = vec!["SELECT a FROM t"; 200].join(" UNION ALL ");
        assert!(sql(&unions).0 >= 199);
        assert!(sql(&unions).1 >= 200);
        let joins = format!("SELECT 1 FROM t {}", "JOIN u ON a = b ".repeat(200));
        assert!(sql(&joins).0 >= 200);
        let tables = format!("SELECT 1 FROM t{}", ", t".repeat(200));
        assert!(sql(&tables).0 >= 200);
    }

    #[test]
    fn the_names_of_a_with_list_multiply() {
        let mut query = "WITH c0 AS (SELECT a FROM t)".to_string();
        for i in 1..=30 {
            let before = i - 1;
            query +=
                &format!(", c{i} AS (SELECT * FROM c{before} UNION ALL SELECT * FROM c{before})");
        }
        query += " SELECT * FROM c30";
        assert!(sql(&query).1 > 1 << 30);
        let query = "WITH x AS NOT MATERIALIZED (SELECT 1), \"Y\" (a, b) AS (SELECT 1, 2 FROM x) \
                     SELECT * FROM x, y";
        assert_eq!(sql(query).1, 5);
        let plain = "WITH x AS (SELECT a FROM t) SELECT a FROM x WHERE a = 1";
        assert_eq!(sql(plain).1, 2);
    }

    #[test]
    fn influxql_has_its_own_texts() {
        let deep = "a + ".repeat(500) + "a";
        // A regular expression must not hide the rest of the query, and not count itself.
        for hidden in [
            format!("SELECT a FROM /x'/ WHERE {deep} > 1 AND b =~ /y'/"),
            format!("SELECT a / 2, '\\'', {deep} / 3 FROM t"),
            format!("SELECT a FROM db.rp./x\"/ WHERE {deep} > 1 AND \"b\\\"\" = '\"'"),
            format!("SELECT a -- '\n , {deep} FROM t"),
            format!("SELECT a /* ' */ , {deep} FROM t"),
            format!("SELECT \"é\" / 'x', {deep} FROM t"),
        ] {
            assert!(influxql(&hidden).0 >= 500, "{hidden:.60}");
        }
        for flat in [
            "SELECT mean(a) FROM t WHERE b =~ /^(((a|b)|c+)+|\\/x)$/ GROUP BY time(1m), /x.*/",
            "SELECT a FROM t WHERE b !~ /(+(+(+/ AND c = '(((('",
        ] {
            assert!(influxql(flat).0 < 8, "{flat}");
        }
        assert!(influxql_tokens("SELECT 'a").is_err());
        assert!(influxql(&format!("SELECT {}a", "(".repeat(500))).0 >= 500);
    }

    #[test]
    fn a_long_text_in_quotes_is_an_error() {
        for (language, quotes) in [
            (Language::Sql, ["'", "'"]),
            (Language::Sql, ["$$", "$$"]),
            (Language::Sql, ["E'", "'"]),
            (Language::InfluxQl, ["'", "'"]),
            (Language::InfluxQl, ["/", "/"]),
        ] {
            let query = |size: usize| {
                let [start, end] = quotes;
                let text = "x".repeat(size);
                format!("SELECT v FROM n WHERE k = {start}{text}{end}")
            };
            assert_eq!(check(language, &query(1000), &LIMITS), Ok(()), "{quotes:?}");
            assert!(
                check(language, &query(1001), &LIMITS).is_err(),
                "{quotes:?}"
            );
        }
    }
}
