//! Families of commands an agent may run without asking each time, once the operator approves
//! the family. Matching compares structure, never text prefixes: SQL is split into tokens and
//! JSON into values, everything outside a declared slot has to be equal, and whatever this
//! module does not fully understand simply does not match, so the command asks as usual.
use crate::{
    operations::{audit, require_scope, AgentRisk, AuditMeta, MAX_COMMENT},
    store::{Principal, Store, StoreError},
};
use heimdall_domain::{IdentityKind, Role};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use uuid::Uuid;

const MAX_SLOTS: usize = 8;
const MAX_PATTERN_BYTES: usize = 8_192;
const MAX_EXAMPLES: usize = 5;
/// Patterns one agent may hold (waiting or active) on one connection.
const MAX_PATTERNS: i64 = 50;
/// Longest value of a slot, whatever the pattern asks.
const MAX_VALUE: usize = 200;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Pattern {
    /// One command in which only the `{{slots}}` change.
    Template {
        command: Value,
        slots: BTreeMap<String, Slot>,
    },
    /// Any plain SELECT on one table with a row limit: no joins, subqueries or functions
    /// besides COUNT, SUM, MIN, MAX and AVG.
    SingleTableSelect {
        /// Empty: any table outside the system catalogues.
        #[serde(default)]
        tables: Vec<String>,
        max_rows: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        database: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Slot {
    #[serde(rename = "type")]
    kind: SlotKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_length: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    values: Option<Vec<String>>,
    /// SQL `IN ({{slot}})` and JSON arrays: how many values fit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_items: Option<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SlotKind {
    Integer,
    Number,
    Date,
    Datetime,
    Uuid,
    Text,
    OneOf,
}

fn digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

fn date(text: &str) -> bool {
    let parts: Vec<&str> = text.split('-').collect();
    matches!(parts.as_slice(), [y, m, d] if y.len() == 4 && m.len() == 2 && d.len() == 2)
        && parts.iter().all(|part| digits(part))
}

impl Slot {
    pub(crate) fn check(&self, name: &str) -> Result<(), String> {
        let bad = |why: &str| Err(format!("slot {name}: {why}"));
        if (self.min.is_some() || self.max.is_some())
            && !matches!(self.kind, SlotKind::Integer | SlotKind::Number)
        {
            return bad("min and max are for integer and number");
        }
        if matches!((self.min, self.max), (Some(min), Some(max)) if min > max) {
            return bad("min is above max");
        }
        if self
            .max_length
            .is_some_and(|max| self.kind != SlotKind::Text || !(1..=MAX_VALUE).contains(&max))
        {
            return bad("max_length is for text, from 1 to 200");
        }
        if self.max_items.is_some_and(|max| !(1..=500).contains(&max)) {
            return bad("max_items goes from 1 to 500");
        }
        match (&self.values, self.kind) {
            (Some(values), SlotKind::OneOf) => {
                if values.is_empty()
                    || values.len() > 50
                    || values.iter().any(|value| {
                        value.is_empty()
                            || value.chars().count() > MAX_VALUE
                            || value.chars().any(char::is_control)
                    })
                {
                    return bad("values needs 1 to 50 short texts");
                }
                Ok(())
            }
            (None, SlotKind::OneOf) => bad("one_of needs values"),
            (Some(_), _) => bad("values is for one_of"),
            (None, _) => Ok(()),
        }
    }

    pub(crate) fn accepts(&self, raw: &str) -> bool {
        if raw.is_empty() || raw.chars().count() > MAX_VALUE || raw.chars().any(char::is_control) {
            return false;
        }
        let within = |value: f64| {
            self.min.is_none_or(|min| value >= min as f64)
                && self.max.is_none_or(|max| value <= max as f64)
        };
        match self.kind {
            SlotKind::Integer => raw.parse::<i64>().is_ok_and(|value| {
                digits(raw.strip_prefix('-').unwrap_or(raw))
                    && self.min.is_none_or(|min| value >= min)
                    && self.max.is_none_or(|max| value <= max)
            }),
            SlotKind::Number => {
                let plain = raw.strip_prefix('-').unwrap_or(raw);
                let (whole, fraction) = plain.split_once('.').unwrap_or((plain, "0"));
                digits(whole) && digits(fraction) && raw.parse::<f64>().is_ok_and(within)
            }
            SlotKind::Date => date(raw),
            SlotKind::Datetime => {
                raw.get(..10).is_some_and(date)
                    && raw.len() <= 40
                    && raw[10..].chars().all(|c| {
                        c.is_ascii_digit() || matches!(c, 'T' | 'Z' | ' ' | ':' | '.' | '+' | '-')
                    })
            }
            SlotKind::Uuid => raw.len() == 36 && Uuid::parse_str(raw).is_ok(),
            SlotKind::Text => raw.chars().count() <= self.max_length.unwrap_or(100),
            SlotKind::OneOf => self
                .values
                .as_ref()
                .is_some_and(|values| values.iter().any(|value| value == raw)),
        }
    }

    fn numeric(&self) -> bool {
        matches!(self.kind, SlotKind::Integer | SlotKind::Number)
    }
}

// --- Text with slots ------------------------------------------------------------------------

#[derive(Debug, PartialEq)]
enum Segment {
    Text(String),
    Slot(String),
}

fn segments(text: &str) -> Result<Vec<Segment>, String> {
    let mut out = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find("{{") {
        if start > 0 {
            out.push(Segment::Text(rest[..start].to_owned()));
        } else if matches!(out.last(), Some(Segment::Slot(_))) {
            return Err("two slots need fixed text between them".into());
        }
        let after = &rest[start + 2..];
        let end = after.find("}}").ok_or("a {{ is never closed")?;
        let name = after[..end].trim();
        if name.is_empty()
            || name.len() > 40
            || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err("slot names use letters, digits and _".into());
        }
        out.push(Segment::Slot(name.to_owned()));
        rest = &after[end + 2..];
    }
    if !rest.is_empty() {
        out.push(Segment::Text(rest.to_owned()));
    }
    Ok(out)
}

/// Where a slot sits, which decides the characters its value may have besides its type.
#[derive(Clone, Copy, PartialEq)]
enum Place {
    /// Inside a quoted SQL literal or a whole JSON string: it cannot get out of there.
    Contained,
    /// Loose in a text with a syntax of its own: only characters that mean nothing to it.
    Loose,
    /// HTTP path; past the `?`, also percent-encoded bytes.
    Url,
    /// Inside a shell command.
    Shell,
}

fn unreserved(raw: &str) -> bool {
    raw.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'~' | b'-'))
        && !raw.contains("..")
        && raw != "."
}

fn query_value(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'%' => {
                let code = raw
                    .get(at + 1..at + 3)
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok());
                if !code.is_some_and(|code| code >= 0x20 && code != 0x7f) {
                    return false;
                }
                at += 3;
            }
            b if b.is_ascii_alphanumeric() || b".~_-+,:@".contains(&b) => at += 1,
            _ => return false,
        }
    }
    !raw.contains("..")
}

/// One word with nothing the shell expands, that no program takes for an option or a way out
/// of a folder.
fn shell_word(raw: &str) -> bool {
    raw.bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"._:+-".contains(&b))
        && !raw.starts_with('-')
        && !raw.contains("..")
        && raw != "."
}

/// Whether what follows `before` in a shell command would name a program to run.
fn names_program(before: &str) -> bool {
    let word = before.trim_end_matches(|c: char| !c.is_whitespace() && !";|&()`{}!".contains(c));
    let before = word.trim_end_matches([' ', '\t']);
    before.is_empty()
        || before.ends_with(['\n', ';', '|', '&', '(', '`', '{', '!'])
        || matches!(
            before.rsplit(char::is_whitespace).next(),
            Some(
                "sudo"
                    | "doas"
                    | "env"
                    | "nohup"
                    | "time"
                    | "exec"
                    | "xargs"
                    | "eval"
                    | "command"
                    | "nice"
                    | "then"
                    | "do"
                    | "else"
                    | "if"
                    | "while"
                    | "until"
                    | "source"
                    | "-c"
                    | "-exec"
            )
        )
}

fn fits(slot: &Slot, raw: &str, place: Place, in_query: bool) -> bool {
    slot.accepts(raw)
        && match place {
            Place::Contained => true,
            Place::Url if in_query => query_value(raw),
            Place::Url => unreserved(raw),
            Place::Shell => slot.kind == SlotKind::OneOf || shell_word(raw),
            // The operator read each `one_of` value; the other types have a strict format.
            Place::Loose => slot.kind != SlotKind::Text || unreserved(raw),
        }
}

/// Does `text` equal the segments with acceptable values in the slots?
fn matches_text(
    pattern: &[Segment],
    slots: &BTreeMap<String, Slot>,
    text: &str,
    place: Place,
) -> bool {
    fn step(
        pattern: &[Segment],
        slots: &BTreeMap<String, Slot>,
        text: &str,
        place: Place,
        in_query: bool,
        failed: &mut std::collections::HashSet<(usize, usize)>,
    ) -> bool {
        let Some((first, rest)) = pattern.split_first() else {
            return text.is_empty();
        };
        if !failed.insert((pattern.len(), text.len())) {
            return false;
        }
        match first {
            Segment::Text(fixed) => text.strip_prefix(fixed.as_str()).is_some_and(|after| {
                let in_query = in_query || fixed.contains('?');
                step(rest, slots, after, place, in_query, failed)
            }),
            Segment::Slot(name) => slots.get(name).is_some_and(|slot| {
                text.char_indices()
                    .map(|(at, c)| at + c.len_utf8())
                    .take(MAX_VALUE)
                    .any(|end| {
                        fits(slot, &text[..end], place, in_query)
                            && step(rest, slots, &text[end..], place, in_query, failed)
                    })
            }),
        }
    }
    let mut failed = std::collections::HashSet::new();
    step(pattern, slots, text, place, false, &mut failed)
}

// --- SQL ------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Word(String),
    Number(String),
    /// A string literal, without its quotes and with `''` undone.
    Text(String),
    /// A quoted name, exactly as written.
    Quoted(String),
    Sign(char),
    /// `{{name}}` standing for a whole literal; only in templates.
    Slot(String),
}

fn is_sql(kind: &str) -> bool {
    matches!(
        kind,
        "postgres" | "sql_server" | "mysql" | "mariadb" | "oracle" | "sqlite" | "cassandra"
    )
}

/// Splits one statement. Refuses what makes two readers disagree on where a literal ends:
/// comments, backslashes, dollar quoting, prefixed strings and a second statement.
fn tokens(kind: &str, sql: &str, template: bool) -> Result<Vec<Token>, String> {
    let mysql = matches!(kind, "mysql" | "mariadb");
    let brackets = matches!(kind, "sql_server" | "sqlite");
    let backticks = mysql || kind == "sqlite";
    let dollar_names = mysql || matches!(kind, "sql_server" | "oracle");
    let chars: Vec<char> = sql.chars().collect();
    let refuse = |why: &str| Err(format!("SQL patterns do not take {why}"));
    let mut out = Vec::new();
    let mut at = 0;
    // Reads up to the closing quote; the quote doubled is part of the content.
    let quoted = |start: usize, close: char| -> Option<(String, usize)> {
        let mut content = String::new();
        let mut at = start;
        loop {
            let c = *chars.get(at)?;
            if c == close {
                if chars.get(at + 1) == Some(&close) {
                    at += 1;
                } else {
                    return Some((content, at + 1));
                }
            }
            content.push(c);
            at += 1;
        }
    };
    if sql.contains('\\') {
        return refuse("backslashes");
    }
    while at < chars.len() {
        let c = chars[at];
        let next = chars.get(at + 1).copied();
        match c {
            ' ' | '\t' | '\r' | '\n' => at += 1,
            '-' if next == Some('-') => return refuse("comments"),
            '/' if next == Some('*') || (kind == "cassandra" && next == Some('/')) => {
                return refuse("comments")
            }
            '#' if mysql => return refuse("comments"),
            '\'' => {
                let (content, end) = quoted(at + 1, '\'').ok_or("a quote is never closed")?;
                out.push(Token::Text(content));
                at = end;
            }
            '"' => {
                let (content, end) = quoted(at + 1, '"').ok_or("a quote is never closed")?;
                out.push(Token::Quoted(content));
                at = end;
            }
            '`' if backticks => {
                let (content, end) = quoted(at + 1, '`').ok_or("a quote is never closed")?;
                out.push(Token::Quoted(content));
                at = end;
            }
            '[' if brackets => {
                let (content, end) = quoted(at + 1, ']').ok_or("a bracket is never closed")?;
                out.push(Token::Quoted(content));
                at = end;
            }
            '{' if template && next == Some('{') => {
                let rest: String = chars[at..].iter().collect();
                let end = rest.find("}}").ok_or("a {{ is never closed")? + 2;
                match segments(&rest[..end])?.as_slice() {
                    [Segment::Slot(name)] => out.push(Token::Slot(name.clone())),
                    _ => return Err("slot names use letters, digits and _".into()),
                }
                at += rest[..end].chars().count();
            }
            ';' => {
                if chars[at + 1..].iter().all(|c| c.is_whitespace()) {
                    break;
                }
                return refuse("more than one statement");
            }
            '{' | '}' | '`' => return refuse("braces or backticks here"),
            '$' => return refuse("dollar signs here"),
            c if c.is_ascii_digit() => {
                let start = at;
                while chars
                    .get(at)
                    .is_some_and(|c| c.is_alphanumeric() || matches!(c, '_' | '.'))
                {
                    at += 1;
                }
                if chars.get(at) == Some(&'\'') {
                    return refuse("prefixed strings");
                }
                out.push(Token::Number(chars[start..at].iter().collect()));
            }
            c if c.is_alphabetic() || matches!(c, '_' | '@' | '#') => {
                let start = at;
                while chars.get(at).is_some_and(|c| {
                    c.is_alphanumeric()
                        || matches!(c, '_' | '@')
                        || (*c == '#' && !mysql)
                        || (*c == '$' && dollar_names)
                }) {
                    at += 1;
                }
                let word: String = chars[start..at].iter().collect();
                if chars.get(at) == Some(&'\'') {
                    // N'…' is the same text; E'…', q'…' and the others have other rules.
                    if !word.eq_ignore_ascii_case("n") {
                        return refuse("prefixed strings");
                    }
                    continue;
                }
                out.push(Token::Word(word));
            }
            c if c.is_ascii_punctuation() => {
                out.push(Token::Sign(c));
                at += 1;
            }
            _ => return refuse("this character"),
        }
    }
    if out.is_empty() {
        return Err("the statement is empty".into());
    }
    Ok(out)
}

/// One literal at the start of `found`: its text, whether it is a number, and the tokens used.
fn literal(found: &[Token]) -> Option<(String, bool, usize)> {
    match found {
        [Token::Number(number), ..] => Some((number.clone(), true, 1)),
        [Token::Sign('-'), Token::Number(number), ..] => Some((format!("-{number}"), true, 2)),
        [Token::Text(text), ..] => Some((text.clone(), false, 1)),
        _ => None,
    }
}

fn matches_sql(pattern: &[Token], found: &[Token], slots: &BTreeMap<String, Slot>) -> bool {
    let mut at = 0;
    for token in pattern {
        match token {
            Token::Slot(name) => {
                let Some(slot) = slots.get(name) else {
                    return false;
                };
                let mut count = 0;
                loop {
                    let Some((raw, number, used)) = literal(&found[at..]) else {
                        return false;
                    };
                    let form = slot.kind == SlotKind::OneOf || number == slot.numeric();
                    if !form || !slot.accepts(&raw) {
                        return false;
                    }
                    at += used;
                    count += 1;
                    if count < slot.max_items.unwrap_or(1)
                        && found.get(at) == Some(&Token::Sign(','))
                    {
                        at += 1;
                    } else {
                        break;
                    }
                }
            }
            Token::Text(text) if text.contains("{{") => {
                let (Ok(segments), Some(Token::Text(raw))) = (segments(text), found.get(at)) else {
                    return false;
                };
                if !matches_text(&segments, slots, raw, Place::Contained) {
                    return false;
                }
                at += 1;
            }
            fixed => {
                if found.get(at) != Some(fixed) {
                    return false;
                }
                at += 1;
            }
        }
    }
    at == found.len()
}

/// A strict reader for `SingleTableSelect`. Table aliases and column names after a value need
/// `AS`: without it, a stray word could be a second statement in T-SQL.
struct Select<'a> {
    kind: &'a str,
    tokens: &'a [Token],
    at: usize,
}

const RESERVED: &[&str] = &[
    "SELECT",
    "FROM",
    "WHERE",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "MINUS",
    "INTO",
    "JOIN",
    "ON",
    "GROUP",
    "ORDER",
    "BY",
    "HAVING",
    "LIMIT",
    "OFFSET",
    "FETCH",
    "FOR",
    "WITH",
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "EXEC",
    "EXECUTE",
    "CALL",
    "DROP",
    "ALTER",
    "CREATE",
    "TRUNCATE",
    "GRANT",
    "REVOKE",
    "SHUTDOWN",
    "NEXTVAL",
    "CURRVAL",
    "AS",
    "AND",
    "OR",
    "NOT",
    "IN",
    "IS",
    "NULL",
    "LIKE",
    "ILIKE",
    "BETWEEN",
    "CASE",
    "WHEN",
    "EXISTS",
    "DISTINCT",
    "TOP",
    "LATERAL",
    "OUTFILE",
    "DUMPFILE",
    "PROCEDURE",
    "LOCK",
];

impl Select<'_> {
    fn word(&mut self, wanted: &str) -> bool {
        let found = matches!(self.tokens.get(self.at), Some(Token::Word(word)) if word.eq_ignore_ascii_case(wanted));
        self.at += usize::from(found);
        found
    }

    fn sign(&mut self, wanted: char) -> bool {
        let found = self.tokens.get(self.at) == Some(&Token::Sign(wanted));
        self.at += usize::from(found);
        found
    }

    fn name(&mut self) -> Option<String> {
        let name = match self.tokens.get(self.at)? {
            Token::Word(word)
                if !RESERVED.iter().any(|r| r.eq_ignore_ascii_case(word))
                    && !word.contains(['@', '#']) =>
            {
                word.clone()
            }
            Token::Quoted(name) if !name.is_empty() => name.clone(),
            _ => return None,
        };
        self.at += 1;
        Some(name)
    }

    fn path(&mut self) -> Option<Vec<String>> {
        let mut parts = vec![self.name()?];
        while self.sign('.') {
            parts.push(self.name()?);
        }
        (parts.len() <= 3).then_some(parts)
    }

    fn count(&mut self) -> Option<u32> {
        let Some(Token::Number(number)) = self.tokens.get(self.at) else {
            return None;
        };
        self.at += 1;
        digits(number).then(|| number.parse().ok()).flatten()
    }

    fn literal(&mut self) -> Option<()> {
        if self.word("TRUE") || self.word("FALSE") {
            return Some(());
        }
        let (raw, number, used) = literal(&self.tokens[self.at..])?;
        self.at += used;
        (!number || raw.trim_start_matches('-').parse::<f64>().is_ok()).then_some(())
    }

    fn aggregate(&mut self) -> Option<()> {
        self.sign('(').then_some(())?;
        if !self.sign('*') {
            self.word("DISTINCT");
            self.path()?;
        }
        self.sign(')').then_some(())
    }

    /// The column list; `true` when every column is an aggregate.
    fn columns(&mut self) -> Option<bool> {
        let mut aggregates = true;
        loop {
            if self.sign('*') {
                aggregates = false;
            } else {
                let calls = matches!(self.tokens.get(self.at + 1), Some(Token::Sign('(')));
                if calls {
                    ["COUNT", "SUM", "MIN", "MAX", "AVG"]
                        .iter()
                        .any(|name| self.word(name))
                        .then_some(())?;
                    self.aggregate()?;
                } else {
                    self.path()?;
                    aggregates = false;
                }
                if self.word("AS") {
                    self.name()?;
                }
            }
            if !self.sign(',') {
                return Some(aggregates);
            }
        }
    }

    fn condition(&mut self, depth: usize) -> Option<()> {
        if depth > 16 {
            return None;
        }
        loop {
            self.word("NOT");
            if self.sign('(') {
                self.condition(depth + 1)?;
                self.sign(')').then_some(())?;
            } else {
                self.comparison()?;
            }
            if !self.word("AND") && !self.word("OR") {
                return Some(());
            }
        }
    }

    fn operand(&mut self) -> Option<()> {
        self.literal().or_else(|| self.path().map(|_| ()))
    }

    fn comparison(&mut self) -> Option<()> {
        self.operand()?;
        if self.word("IS") {
            self.word("NOT");
            return self.word("NULL").then_some(());
        }
        let negated = self.word("NOT");
        if self.word("IN") {
            self.sign('(').then_some(())?;
            loop {
                self.literal()?;
                if !self.sign(',') {
                    return self.sign(')').then_some(());
                }
            }
        }
        if self.word("BETWEEN") {
            self.literal()?;
            self.word("AND").then_some(())?;
            return self.literal();
        }
        if self.word("LIKE") || self.word("ILIKE") {
            return self.literal();
        }
        if negated {
            return None;
        }
        if self.sign('=') {
        } else if self.sign('<') {
            let _ = self.sign('>') || self.sign('=');
        } else if self.sign('>') {
            self.sign('=');
        } else if self.sign('!') {
            self.sign('=').then_some(())?;
        } else {
            return None;
        }
        self.operand()
    }

    /// The table and the row limit (0 when only aggregates come back).
    fn statement(&mut self) -> Option<(Vec<String>, u32)> {
        self.word("SELECT").then_some(())?;
        self.word("DISTINCT");
        let mut limit = None;
        if self.kind == "sql_server" && self.word("TOP") {
            let open = self.sign('(');
            limit = Some(self.count()?);
            if open {
                self.sign(')').then_some(())?;
            }
        }
        let aggregates = self.columns()?;
        self.word("FROM").then_some(())?;
        let table = self.path()?;
        if self.word("AS") {
            self.name()?;
        }
        if self.kind == "sql_server" && self.word("WITH") {
            let nolock = self.sign('(') && self.word("NOLOCK") && self.sign(')');
            nolock.then_some(())?;
        }
        if self.word("WHERE") {
            self.condition(0)?;
        }
        let mut grouped = false;
        if self.word("GROUP") {
            self.word("BY").then_some(())?;
            grouped = true;
            loop {
                self.path()?;
                if !self.sign(',') {
                    break;
                }
            }
        }
        if self.word("ORDER") {
            self.word("BY").then_some(())?;
            loop {
                if self.count().is_none() {
                    self.path()?;
                }
                let _ = self.word("ASC") || self.word("DESC");
                if !self.sign(',') {
                    break;
                }
            }
        }
        let rows = |select: &mut Self| select.word("ROWS") || select.word("ROW");
        if matches!(self.kind, "postgres" | "mysql" | "mariadb" | "sqlite") && self.word("LIMIT") {
            limit = Some(self.count()?);
            if self.word("OFFSET") {
                self.count()?;
            }
        } else if !matches!(self.kind, "mysql" | "mariadb" | "sqlite") {
            if self.word("OFFSET") {
                self.count()?;
                rows(self).then_some(())?;
            }
            if self.word("FETCH") {
                (self.word("NEXT") || self.word("FIRST")).then_some(())?;
                let fetched = self.count()?;
                (rows(self) && self.word("ONLY")).then_some(())?;
                limit = Some(limit.unwrap_or(fetched).min(fetched));
            }
        }
        if self.at != self.tokens.len() {
            return None;
        }
        match limit {
            Some(limit) => Some((table, limit)),
            None if aggregates && !grouped => Some((table, 0)),
            None => None,
        }
    }
}

fn select_matches(
    kind: &str,
    tables: &[String],
    max_rows: u32,
    database: Option<&str>,
    command: &Value,
) -> bool {
    let Some(object) = command.as_object() else {
        return false;
    };
    let text = |name: &str| {
        object
            .get(name)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
    };
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "statement" | "database"))
        || object
            .get("database")
            .is_some_and(|value| !value.is_string() && !value.is_null())
        || text("database") != database
    {
        return false;
    }
    let Some(Ok(found)) = text("statement").map(|sql| tokens(kind, sql, false)) else {
        return false;
    };
    let mut select = Select {
        kind,
        tokens: &found,
        at: 0,
    };
    let Some((table, rows)) = select.statement() else {
        return false;
    };
    if rows > max_rows {
        return false;
    }
    if tables.is_empty() {
        // Any table, but only of this database and never the catalogue with logins and keys.
        const SYSTEM: &[&str] = &[
            "sys",
            "pg_catalog",
            "information_schema",
            "mysql",
            "performance_schema",
            "master",
            "msdb",
            "system",
            "guest",
        ];
        return table.len() <= 2
            && table.iter().all(|part| {
                let part = part.to_lowercase();
                !SYSTEM.contains(&part.as_str())
                    && ![
                        "pg_", "sqlite_", "sys", "dba_", "all_", "user_", "v$", "gv$",
                    ]
                    .iter()
                    .any(|prefix| part.starts_with(prefix))
            });
    }
    // Names that differ only in case are different tables on PostgreSQL and MySQL.
    let folds = matches!(kind, "sql_server" | "sqlite" | "oracle");
    tables.iter().any(|allowed| {
        let allowed = table_parts(kind, allowed);
        allowed.is_some_and(|allowed| {
            allowed.len() == table.len()
                && allowed
                    .iter()
                    .zip(&table)
                    .all(|(a, b)| a == b || (folds && a.to_lowercase() == b.to_lowercase()))
        })
    })
}

fn table_parts(kind: &str, name: &str) -> Option<Vec<String>> {
    let found = tokens(kind, name, false).ok()?;
    let mut select = Select {
        kind,
        tokens: &found,
        at: 0,
    };
    let path = select.path()?;
    (select.at == found.len()).then_some(path)
}

// --- Commands of the other kinds --------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Field {
    Sql,
    Url,
    /// A JSON document: whole values may be slots.
    Json,
    /// A list of arguments; the first one, the command's name, is fixed.
    Args,
    /// Free text of another syntax; `true` when its first word has to be fixed.
    Text(bool),
    /// A JSON document or, when it is a string, free text.
    Body,
    /// A shell command: a slot is one plain word, never the program.
    Shell,
}

/// The fields of each kind that may hold slots. All the others have to be equal.
fn field(kind: &str, name: &str) -> Option<Field> {
    Some(match (kind, name) {
        (kind, "statement") if is_sql(kind) => Field::Sql,
        ("http" | "elasticsearch" | "opensearch" | "s3" | "minio", "path") => Field::Url,
        ("s3" | "minio", "query") => Field::Text(false),
        ("http" | "elasticsearch" | "opensearch", "body") => Field::Body,
        ("graphql", "variables") | ("mongo", "command") | ("dynamodb" | "sqs", "payload") => {
            Field::Json
        }
        ("graphql", "query")
        | ("soap", "envelope")
        | ("sftp", "path")
        | ("rabbitmq", "body")
        | ("kafka", "key" | "value") => Field::Text(false),
        ("ssh", "command") => Field::Shell,
        ("memcached", "command") => Field::Text(true),
        ("redis", "args") => Field::Args,
        _ => return None,
    })
}

/// Keys whose value is code run by the target.
const CODE_KEYS: &[&str] = &[
    "$where",
    "$function",
    "$accumulator",
    "script",
    "mapReduce",
    "eval",
];

fn matches_json(
    pattern: &Value,
    found: &Value,
    slots: &BTreeMap<String, Slot>,
    dollar_is_code: bool,
) -> bool {
    match (pattern, found) {
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter().all(|(key, value)| {
                    b.get(key)
                        .is_some_and(|found| matches_json(value, found, slots, dollar_is_code))
                })
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|(a, b)| matches_json(a, b, slots, dollar_is_code))
        }
        (Value::String(text), found) if text.contains("{{") => {
            let Ok(parts) = segments(text) else {
                return false;
            };
            let [Segment::Slot(name)] = parts.as_slice() else {
                return found
                    .as_str()
                    .is_some_and(|raw| matches_text(&parts, slots, raw, Place::Loose));
            };
            let Some(slot) = slots.get(name) else {
                return false;
            };
            let one = |value: &Value| match value {
                Value::Number(number) => {
                    (slot.numeric() || slot.kind == SlotKind::OneOf)
                        && slot.accepts(&number.to_string())
                }
                // MongoDB reads "$name" as a field, not as text.
                Value::String(raw) => {
                    !slot.numeric()
                        && slot.accepts(raw)
                        && !(dollar_is_code && raw.starts_with('$'))
                }
                _ => false,
            };
            match (slot.max_items, found) {
                (Some(max), Value::Array(items)) => {
                    (1..=max).contains(&items.len()) && items.iter().all(one)
                }
                (_, value) => one(value),
            }
        }
        (a, b) => a == b,
    }
}

fn matches_field(
    kind: &str,
    role: Option<Field>,
    pattern: &Value,
    found: &Value,
    slots: &BTreeMap<String, Slot>,
) -> bool {
    let text = |place: Place| match (pattern.as_str().map(segments), found.as_str()) {
        (Some(Ok(parts)), Some(raw)) => matches_text(&parts, slots, raw, place),
        _ => false,
    };
    match role {
        None => pattern == found,
        Some(Field::Sql) => match (pattern.as_str(), found.as_str()) {
            (Some(pattern), Some(found)) => {
                matches!((tokens(kind, pattern, true), tokens(kind, found, false)), (Ok(pattern), Ok(found)) if matches_sql(&pattern, &found, slots))
            }
            _ => false,
        },
        Some(Field::Url) => text(Place::Url),
        Some(Field::Shell) => text(Place::Shell),
        Some(Field::Text(_)) => text(Place::Loose),
        Some(Field::Body) if pattern.is_string() => text(Place::Loose),
        Some(Field::Json | Field::Body) => matches_json(pattern, found, slots, kind == "mongo"),
        Some(Field::Args) => matches_json(pattern, found, slots, false),
    }
}

/// A command without its empty optional fields.
fn filled(command: &Value) -> Option<Map<String, Value>> {
    let mut object = command.as_object()?.clone();
    object.retain(|_, value| !value.is_null());
    Some(object)
}

/// Every slot written anywhere in a value, and an error for the places that cannot have one.
fn slots_in(
    kind: &str,
    role: Option<Field>,
    value: &Value,
    code: bool,
    used: &mut Vec<String>,
) -> Result<(), String> {
    match value {
        Value::String(text) if text.contains("{{") => {
            if role.is_none() || code {
                return Err("slots are not allowed in this part of the command".into());
            }
            let mut names = |parts: Vec<Segment>| {
                used.extend(parts.into_iter().filter_map(|part| match part {
                    Segment::Slot(name) => Some(name),
                    Segment::Text(_) => None,
                }));
            };
            if role == Some(Field::Sql) {
                for token in tokens(kind, text, true)? {
                    match token {
                        Token::Slot(name) => names(vec![Segment::Slot(name)]),
                        Token::Text(text) => names(segments(&text)?),
                        Token::Quoted(name) if name.contains("{{") => {
                            return Err("a slot stands for a value, not for a name".into())
                        }
                        _ => {}
                    }
                }
                return Ok(());
            }
            let parts = segments(text)?;
            let first = matches!(parts.first(), Some(Segment::Text(first)) if first.contains(' '));
            if role == Some(Field::Text(true)) && !first {
                return Err("the command's first word has to be fixed".into());
            }
            if role == Some(Field::Url)
                && !matches!(parts.first(), Some(Segment::Text(first)) if first.starts_with('/'))
            {
                return Err("the path has to start with /".into());
            }
            if role == Some(Field::Shell) {
                let mut before = String::new();
                for part in &parts {
                    match part {
                        Segment::Text(fixed) => before.push_str(fixed),
                        Segment::Slot(_) if names_program(&before) => {
                            return Err("a slot cannot be the program that runs; write it out or ask for one pattern per program".into())
                        }
                        Segment::Slot(_) => before.push('x'),
                    }
                }
            }
            names(parts);
            Ok(())
        }
        Value::Array(items) => items.iter().enumerate().try_for_each(|(index, item)| {
            let code = code || (role == Some(Field::Args) && index == 0);
            slots_in(kind, role, item, code, used)
        }),
        Value::Object(map) => map.iter().try_for_each(|(key, value)| {
            if key.contains("{{") {
                return Err("a slot stands for a value, not for a key".into());
            }
            let code = code || CODE_KEYS.contains(&key.as_str());
            slots_in(kind, role, value, code, used)
        }),
        _ => Ok(()),
    }
}

impl Pattern {
    /// Refuses, with the reason, a pattern that cannot be matched safely.
    pub fn check(&self, kind: &str) -> Result<(), String> {
        if serde_json::to_vec(self).map_or(true, |wire| wire.len() > MAX_PATTERN_BYTES) {
            return Err("the pattern is too long".into());
        }
        match self {
            Self::Template { command, slots } => {
                if slots.is_empty() || slots.len() > MAX_SLOTS {
                    return Err("a template needs 1 to 8 slots; for one exact command, send it and let the operator choose Always allow".into());
                }
                for (name, slot) in slots {
                    slot.check(name)?;
                }
                let object = filled(command).ok_or("command has to be an object")?;
                let mut used = Vec::new();
                for (name, value) in &object {
                    slots_in(kind, field(kind, name), value, false, &mut used)?;
                }
                used.sort();
                if used.windows(2).any(|pair| pair[0] == pair[1]) {
                    return Err("each slot appears once; give the second one another name".into());
                }
                if used.iter().ne(slots.keys()) {
                    return Err("the slots in the command and in `slots` are not the same".into());
                }
                for (name, slot) in slots {
                    if slot.max_items.is_some() && !takes_list(kind, &object, name) {
                        return Err(format!("slot {name}: max_items works only in SQL IN ({{{{{name}}}}}) and as a whole JSON value"));
                    }
                }
                Ok(())
            }
            Self::SingleTableSelect {
                tables, max_rows, ..
            } => {
                if !is_sql(kind) || kind == "cassandra" {
                    return Err("single_table_select is for SQL databases".into());
                }
                if !(1..=10_000).contains(max_rows) {
                    return Err("max_rows goes from 1 to 10000".into());
                }
                if tables.len() > 50 {
                    return Err("up to 50 tables".into());
                }
                match tables.iter().find(|name| table_parts(kind, name).is_none()) {
                    Some(name) => Err(format!("{name} is not a table name")),
                    None => Ok(()),
                }
            }
        }
    }

    pub fn matches(&self, kind: &str, command: &Value) -> bool {
        match self {
            Self::Template {
                command: pattern,
                slots,
            } => {
                let (Some(pattern), Some(found)) = (filled(pattern), filled(command)) else {
                    return false;
                };
                pattern.len() == found.len()
                    && pattern.iter().all(|(name, value)| {
                        found.get(name).is_some_and(|found| {
                            matches_field(kind, field(kind, name), value, found, slots)
                        })
                    })
            }
            Self::SingleTableSelect {
                tables,
                max_rows,
                database,
            } => select_matches(kind, tables, *max_rows, database.as_deref(), command),
        }
    }

    /// Best reading of the command: `true` when it only reads. The console warns otherwise.
    pub fn reads_only(&self, kind: &str) -> bool {
        let Self::Template { command, .. } = self else {
            return true;
        };
        let word = |name: &str| command[name].as_str().unwrap_or("").trim().to_uppercase();
        if is_sql(kind) {
            let Ok(found) = tokens(kind, command["statement"].as_str().unwrap_or(""), true) else {
                return false;
            };
            let words: Vec<String> = found
                .iter()
                .filter_map(|token| match token {
                    Token::Word(word) => Some(word.to_uppercase()),
                    _ => None,
                })
                .collect();
            return matches!(
                words.first().map(String::as_str),
                Some("SELECT" | "WITH" | "SHOW" | "DESCRIBE" | "DESC")
            ) && !words.iter().any(|word| {
                matches!(
                    word.as_str(),
                    "INTO"
                        | "INSERT"
                        | "UPDATE"
                        | "DELETE"
                        | "MERGE"
                        | "EXEC"
                        | "EXECUTE"
                        | "DROP"
                        | "ALTER"
                        | "CREATE"
                        | "TRUNCATE"
                        | "CALL"
                )
            });
        }
        match kind {
            "http" | "s3" | "minio" | "elasticsearch" | "opensearch" => {
                matches!(word("method").as_str(), "GET" | "HEAD")
            }
            "redis" => {
                let name = command["args"][0].as_str().unwrap_or("").to_uppercase();
                matches!(
                    name.as_str(),
                    "GET"
                        | "MGET"
                        | "HGET"
                        | "HGETALL"
                        | "HMGET"
                        | "EXISTS"
                        | "TTL"
                        | "TYPE"
                        | "LRANGE"
                        | "LLEN"
                        | "SMEMBERS"
                        | "SCARD"
                        | "ZRANGE"
                        | "ZCARD"
                        | "SCAN"
                )
            }
            "memcached" => matches!(
                word("command").split(' ').next(),
                Some("GET" | "GETS" | "MG" | "STATS")
            ),
            "mongo" => command["command"].as_object().is_some_and(|document| {
                ["find", "count", "distinct"]
                    .iter()
                    .any(|name| document.contains_key(*name))
            }),
            "sftp" => matches!(word("action").as_str(), "LIST" | "READ" | "STAT"),
            "graphql" => !word("query").starts_with("MUTATION"),
            _ => false,
        }
    }
}

/// A slot with `max_items` has to be the whole `IN (…)` list or a whole JSON value.
fn takes_list(kind: &str, command: &Map<String, Value>, slot: &str) -> bool {
    fn whole(value: &Value, wanted: &str) -> bool {
        match value {
            Value::String(text) => {
                matches!(segments(text).as_deref(), Ok([Segment::Slot(name)]) if name == wanted)
            }
            Value::Array(items) => items.iter().any(|item| whole(item, wanted)),
            Value::Object(map) => map.values().any(|value| whole(value, wanted)),
            _ => false,
        }
    }
    command.iter().any(|(name, value)| match field(kind, name) {
        Some(Field::Sql) => tokens(kind, value.as_str().unwrap_or(""), true).is_ok_and(|found| {
            found.windows(4).any(|window| {
                matches!(window, [Token::Word(word), Token::Sign('('), Token::Slot(name), Token::Sign(')')]
                    if word.eq_ignore_ascii_case("in") && name == slot)
            })
        }),
        Some(Field::Json | Field::Body) => !value.is_string() && whole(value, slot),
        _ => false,
    })
}

// --- Storage ----------------------------------------------------------------------------------

/// What an agent sends to ask for a pattern.
pub struct PatternInput {
    pub connection_id: String,
    pub pattern: Pattern,
    pub examples: Vec<Value>,
    pub reason: String,
    pub risk: AgentRisk,
}

#[derive(Clone, Serialize)]
pub struct PatternView {
    pub id: String,
    pub connection_id: String,
    pub connection_name: String,
    pub connection_kind: String,
    pub agent_id: String,
    pub agent_name: String,
    /// pending, active, denied, revoked or expired.
    pub state: String,
    pub pattern: Value,
    pub examples: Value,
    pub reason: String,
    pub agent_risk: String,
    pub agent_risk_reason: String,
    pub reads_only: bool,
    pub comment: Option<String>,
    pub created_at: String,
    pub decided_at: Option<String>,
    pub expires_epoch: Option<i64>,
    pub uses: i64,
    pub last_used_at: Option<String>,
}

const VIEW: &str = "SELECT p.id,p.connection_id,c.name,c.kind,p.agent_id,i.display_name,CASE WHEN p.state='active' AND p.expires_epoch<=unixepoch() THEN 'expired' ELSE p.state END,p.pattern_json,p.examples_json,p.reason,p.agent_risk,p.agent_risk_reason,p.comment,p.created_at,p.decided_at,p.expires_epoch,p.uses,p.last_used_at FROM command_patterns p JOIN connections c ON c.id=p.connection_id JOIN identities i ON i.id=p.agent_id WHERE c.revoked_at IS NULL";

fn view(row: &rusqlite::Row<'_>) -> rusqlite::Result<PatternView> {
    let json = |index: usize| -> rusqlite::Result<Value> {
        Ok(serde_json::from_str(&row.get::<_, String>(index)?).unwrap_or(Value::Null))
    };
    let kind: String = row.get(3)?;
    let pattern = json(7)?;
    let reads_only = serde_json::from_value::<Pattern>(pattern.clone())
        .is_ok_and(|pattern| pattern.reads_only(&kind));
    Ok(PatternView {
        id: row.get(0)?,
        connection_id: row.get(1)?,
        connection_name: row.get(2)?,
        connection_kind: kind,
        agent_id: row.get(4)?,
        agent_name: row.get(5)?,
        state: row.get(6)?,
        pattern,
        examples: json(8)?,
        reason: row.get(9)?,
        agent_risk: row.get(10)?,
        agent_risk_reason: row.get(11)?,
        reads_only,
        comment: row.get(12)?,
        created_at: row.get(13)?,
        decided_at: row.get(14)?,
        expires_epoch: row.get(15)?,
        uses: row.get(16)?,
        last_used_at: row.get(17)?,
    })
}

fn internal<E>(_error: E) -> StoreError {
    StoreError::Internal
}

/// The active pattern of this agent that covers the command, counted as used.
pub(crate) fn use_matching(
    db: &rusqlite::Connection,
    connection_id: &str,
    agent_id: &str,
    kind: &str,
    command: &Value,
) -> Result<Option<String>, StoreError> {
    let mut statement = db
        .prepare("SELECT id,pattern_json FROM command_patterns WHERE connection_id=?1 AND agent_id=?2 AND state='active' AND (expires_epoch IS NULL OR expires_epoch>unixepoch()) ORDER BY created_at,id")
        .map_err(internal)?;
    let active = statement
        .query_map(params![connection_id, agent_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(internal)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(internal)?;
    let found = active.into_iter().find(|(_, pattern)| {
        serde_json::from_str::<Pattern>(pattern).is_ok_and(|p| p.matches(kind, command))
    });
    let Some((id, _)) = found else {
        return Ok(None);
    };
    db.execute(
        "UPDATE command_patterns SET uses=uses+1,last_used_at=CURRENT_TIMESTAMP WHERE id=?1",
        [&id],
    )
    .map_err(internal)?;
    Ok(Some(id))
}

impl Store {
    /// Records an agent's request for a pattern; only an operator can approve it. The inner
    /// error says, for the agent, why the pattern cannot be accepted.
    pub fn request_pattern(
        &self,
        actor: &Principal,
        input: PatternInput,
    ) -> Result<Result<PatternView, String>, StoreError> {
        if actor.kind != IdentityKind::Agent || !actor.has(Role::Execute) {
            return Err(StoreError::Forbidden);
        }
        let kind = self.connection(actor, &input.connection_id)?.kind;
        if !input.risk.valid() || input.reason.trim().is_empty() || input.reason.len() > 400 {
            return Ok(Err(
                "reason and risk.reason need 1 to 400 characters, and risk.level low, moderate or high".into(),
            ));
        }
        if let Err(why) = input.pattern.check(kind) {
            return Ok(Err(why));
        }
        if input.examples.is_empty() || input.examples.len() > MAX_EXAMPLES {
            return Ok(Err("send 1 to 5 examples".into()));
        }
        for (index, example) in input.examples.iter().enumerate() {
            if !heimdall_connectors::command::valid(kind, example)
                || !input.pattern.matches(kind, example)
            {
                return Ok(Err(format!(
                    "example {} does not match the pattern; a slot stands for a value (a number, or text in quotes), never for a table, column or keyword, and everything else must be identical",
                    index + 1
                )));
            }
        }
        let pattern = serde_json::to_string(&heimdall_connectors::command::canonical(
            &serde_json::to_value(&input.pattern).map_err(internal)?,
        ))
        .map_err(internal)?;
        let examples = serde_json::to_string(&input.examples).map_err(internal)?;
        if examples.len() > 4 * MAX_PATTERN_BYTES {
            return Ok(Err("the examples are too long".into()));
        }
        let hash = format!("{:x}", Sha256::digest(pattern.as_bytes()));
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        require_scope(&tx, actor, &input.connection_id, Role::Execute)?;
        // The same pattern again is the same request.
        let known: Option<String> = tx
            .query_row(
                "SELECT id FROM command_patterns WHERE connection_id=?1 AND agent_id=?2 AND pattern_hash=?3 AND (state='pending' OR (state='active' AND (expires_epoch IS NULL OR expires_epoch>unixepoch())))",
                params![input.connection_id, actor.id, hash],
                |row| row.get(0),
            )
            .optional()
            .map_err(internal)?;
        let id = match known {
            Some(id) => id,
            None => {
                let held: i64 = tx
                    .query_row(
                        "SELECT count(*) FROM command_patterns WHERE connection_id=?1 AND agent_id=?2 AND (state='pending' OR (state='active' AND (expires_epoch IS NULL OR expires_epoch>unixepoch())))",
                        params![input.connection_id, actor.id],
                        |row| row.get(0),
                    )
                    .map_err(internal)?;
                if held >= MAX_PATTERNS {
                    return Err(StoreError::QueueBudgetExceeded);
                }
                let id = Uuid::new_v4().to_string();
                tx.execute(
                    "INSERT INTO command_patterns(id,connection_id,agent_id,pattern_hash,pattern_json,examples_json,reason,agent_risk,agent_risk_reason) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                    params![id, input.connection_id, actor.id, hash, pattern, examples, input.reason.trim(), input.risk.level, input.risk.reason.trim()],
                )
                .map_err(internal)?;
                audit(
                    &tx,
                    &input.connection_id,
                    &actor.id,
                    "pattern_requested",
                    AuditMeta {
                        details: Some(&json!({ "pattern_id": id })),
                        ..AuditMeta::new("pending")
                    },
                )?;
                id
            }
        };
        tx.commit().map_err(internal)?;
        self.pattern(actor, &id).map(Ok)
    }

    /// One pattern, for the agent that asked or an operator of its connection.
    pub fn pattern(&self, actor: &Principal, id: &str) -> Result<PatternView, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let found = db
            .query_row(&format!("{VIEW} AND p.id=?1"), [id], view)
            .optional()
            .map_err(internal)?
            .ok_or(StoreError::NotFound)?;
        let role = if actor.id == found.agent_id {
            Role::Execute
        } else {
            Role::Approve
        };
        require_scope(&db, actor, &found.connection_id, role)?;
        Ok(found)
    }

    /// The patterns this agent can use now on a connection.
    pub fn active_patterns(
        &self,
        actor: &Principal,
        connection_id: &str,
    ) -> Result<Vec<PatternView>, StoreError> {
        let db = self.db.connect().map_err(internal)?;
        let mut statement = db
            .prepare(&format!("{VIEW} AND p.connection_id=?1 AND p.agent_id=?2 AND p.state='active' AND (p.expires_epoch IS NULL OR p.expires_epoch>unixepoch()) ORDER BY p.created_at"))
            .map_err(internal)?;
        let rows = statement
            .query_map(params![connection_id, actor.id], view)
            .map_err(internal)?;
        rows.collect::<Result<_, _>>().map_err(internal)
    }

    /// Every pattern an operator may decide or revoke, newest first.
    pub fn console_patterns(&self, actor: &Principal) -> Result<Vec<PatternView>, StoreError> {
        if actor.kind != IdentityKind::Operator {
            return Err(StoreError::Forbidden);
        }
        let db = self.db.connect().map_err(internal)?;
        let mut statement = db
            .prepare(&format!("{VIEW} AND p.state IN ('pending','active') ORDER BY p.state='pending' DESC,p.created_at DESC LIMIT 200"))
            .map_err(internal)?;
        let rows = statement
            .query_map([], view)
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?;
        Ok(rows
            .into_iter()
            .filter(|row| require_scope(&db, actor, &row.connection_id, Role::Approve).is_ok())
            .collect())
    }

    /// The operator's answer. `hours` limits an approval; without it, it lasts until revoked.
    pub fn decide_pattern(
        &self,
        actor: &Principal,
        id: &str,
        approve: bool,
        hours: Option<u32>,
        comment: &str,
    ) -> Result<PatternView, StoreError> {
        let comment = comment.trim();
        if comment.chars().count() > MAX_COMMENT
            || hours.is_some_and(|hours| !(1..=8_760).contains(&hours))
        {
            return Err(StoreError::Invalid);
        }
        let state = if approve { "active" } else { "denied" };
        self.change_pattern(actor, id, "pending", state, |tx| {
            tx.execute(
                "UPDATE command_patterns SET state=?2,decided_at=CURRENT_TIMESTAMP,decided_by=?3,comment=NULLIF(?4,''),expires_epoch=CASE WHEN ?5 IS NULL THEN NULL ELSE unixepoch()+?5*3600 END WHERE id=?1 AND state='pending'",
                params![id, state, actor.id, comment, hours.filter(|_| approve)],
            )
        })
    }

    /// Later matching commands ask again; what already ran stays in the history.
    pub fn revoke_pattern(&self, actor: &Principal, id: &str) -> Result<PatternView, StoreError> {
        self.change_pattern(actor, id, "active", "revoked", |tx| {
            tx.execute(
                "UPDATE command_patterns SET state='revoked' WHERE id=?1 AND state='active'",
                [id],
            )
        })
    }

    fn change_pattern(
        &self,
        actor: &Principal,
        id: &str,
        from: &str,
        to: &str,
        change: impl FnOnce(&rusqlite::Transaction<'_>) -> rusqlite::Result<usize>,
    ) -> Result<PatternView, StoreError> {
        // An agent never decides a pattern, not even with agent approval turned on.
        if actor.kind != IdentityKind::Operator {
            return Err(StoreError::Forbidden);
        }
        let mut db = self.db.connect().map_err(internal)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        let (connection_id, state): (String, String) = tx
            .query_row(
                "SELECT connection_id,state FROM command_patterns WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(internal)?
            .ok_or(StoreError::NotFound)?;
        require_scope(&tx, actor, &connection_id, Role::Approve)?;
        if state != from || change(&tx).map_err(internal)? != 1 {
            return Err(StoreError::Conflict);
        }
        audit(
            &tx,
            &connection_id,
            &actor.id,
            match to {
                "active" => "pattern_approved",
                "denied" => "pattern_denied",
                _ => "pattern_revoked",
            },
            AuditMeta {
                details: Some(&json!({ "pattern_id": id })),
                ..AuditMeta::new(to)
            },
        )?;
        tx.commit().map_err(internal)?;
        self.pattern(actor, id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template(command: Value, slots: Value) -> Pattern {
        Pattern::Template {
            command,
            slots: serde_json::from_value(slots).unwrap(),
        }
    }

    #[test]
    fn sql_template_varies_only_its_slots() {
        let pattern = template(
            json!({"statement": "SELECT id, name FROM dbo.Orders WHERE id = {{id}} AND day >= {{day}} AND code LIKE 'A-{{code}}%' AND kind IN ({{kinds}})", "database": "shop"}),
            json!({"id": {"type": "integer", "min": 1}, "day": {"type": "date"}, "code": {"type": "text", "max_length": 10}, "kinds": {"type": "integer", "max_items": 3}}),
        );
        pattern.check("sql_server").unwrap();
        assert!(pattern.reads_only("sql_server"));
        let run = |sql: &str| {
            pattern.matches("sql_server", &json!({"statement": sql, "database": "shop"}))
        };
        let good = "SELECT id, name FROM dbo.Orders WHERE id = 7 AND day >= '2026-01-02' AND code LIKE 'A-it''s%' AND kind IN (1, 2, 3)";
        assert!(run(good));
        assert!(run(&good.replace("AND day", "\n  AND  day")));
        assert!(run(&format!("{good};")));
        for (from, to) in [
            ("id = 7", "id = 0"),
            ("id = 7", "id = 7 OR 1 = 1"),
            ("id = 7", "id = (SELECT 7)"),
            ("id = 7", "id = '7'"),
            ("id = 7", "id = 7 --"),
            ("id = 7", "id = 7 /* x */"),
            ("id = 7", "id = id"),
            ("(1, 2, 3)", "(1, 2, 3, 4)"),
            ("(1, 2, 3)", "(1, 2, 3) DROP TABLE x"),
            ("(1, 2, 3)", "(1, 2, 3); DROP TABLE x"),
            ("dbo.Orders", "dbo.Users"),
            ("SELECT id", "SELECT password, id"),
            ("'2026-01-02'", "'2026-01-02' OR ''=''"),
            ("'2026-01-02'", "GETDATE()"),
            ("'A-it''s%'", "'A-it' + 's%'"),
            ("'A-it''s%'", "'A-this is too long%'"),
        ] {
            assert!(!run(&good.replace(from, to)), "{to}");
        }
        // Another database, or a field the pattern does not have, is another command.
        assert!(!pattern.matches("sql_server", &json!({"statement": good, "database": "hr"})));
        assert!(!pattern.matches("sql_server", &json!({ "statement": good })));
    }

    #[test]
    fn shell_slots_are_one_plain_word_and_never_the_program() {
        let slots = json!({"unit": {"type": "text"}, "lines": {"type": "integer", "max": 500}});
        let pattern = template(
            json!({"command": "journalctl -u {{unit}} -n {{lines}} | grep -i error"}),
            slots,
        );
        pattern.check("ssh").unwrap();
        assert!(!pattern.reads_only("ssh"));
        let run = |unit: &str, lines: &str| {
            let command = format!("journalctl -u {unit} -n {lines} | grep -i error");
            pattern.matches("ssh", &json!({ "command": command }))
        };
        assert!(run("nginx.service", "100"));
        for bad in [
            "x; rm -rf /",
            "x && id",
            "$(id)",
            "`id`",
            "a b",
            "--flush",
            "../x",
            "x|sh",
            "x\nid",
            "~root",
            "a/b",
            "'x'",
            "x>y",
            "*",
            "",
        ] {
            assert!(!run(bad, "100"), "{bad}");
        }
        assert!(!run("nginx", "501") && !run("nginx", "-5"));
        let extra = json!({"command": "journalctl -u a -n 1 | grep -i error", "stdin": "x"});
        assert!(!pattern.matches("ssh", &extra));
        for command in [
            "{{x}} status",
            "sudo {{x}}",
            "ls; {{x}}",
            "ls | {{x}}",
            "ls && ./run-{{x}}",
            "echo $({{x}})",
            "sh -c {{x}}",
            "ls\n{{x}}",
            "sh -c 'a; {{x}}'",
        ] {
            let pattern = template(
                json!({ "command": command }),
                json!({"x": {"type": "text"}}),
            );
            assert!(pattern.check("ssh").is_err(), "{command}");
        }
    }

    #[test]
    fn sql_readers_never_disagree_on_where_text_ends() {
        let pattern = |kind: &str| {
            let pattern = template(
                json!({"statement": "SELECT * FROM t WHERE a = {{a}} AND b = {{b}}"}),
                json!({"a": {"type": "text"}, "b": {"type": "text"}}),
            );
            pattern.check(kind).unwrap();
            pattern
        };
        for (kind, sql) in [
            (
                "mysql",
                r"SELECT * FROM t WHERE a = '\' AND b = ' OR 1=1 -- '",
            ),
            ("mysql", "SELECT * FROM t WHERE a = 'x' AND b = 'y' # z"),
            ("postgres", r"SELECT * FROM t WHERE a = E'\'' AND b = 'y'"),
            ("postgres", "SELECT * FROM t WHERE a = $$x$$ AND b = 'y'"),
            ("oracle", "SELECT * FROM t WHERE a = q'[x' AND b = 'y]'"),
            ("mysql", "SELECT * FROM t WHERE a = _utf8'x' AND b = 'y'"),
            (
                "sql_server",
                "SELECT * FROM t WHERE a = 'x' AND b = 'y' SHUTDOWN",
            ),
            ("sql_server", "SELECT * FROM t WHERE a = 'x' AND b = 'y"),
            ("postgres", "SELECT * FROM t WHERE a = 'x'\u{a0}AND b = 'y'"),
        ] {
            assert!(
                !pattern(kind).matches(kind, &json!({ "statement": sql })),
                "{kind}: {sql}"
            );
        }
        assert!(pattern("sql_server").matches(
            "sql_server",
            &json!({"statement": "SELECT * FROM t WHERE a = N'x; DROP TABLE t --' AND b = 'y'"})
        ));
    }

    #[test]
    fn http_and_json_templates() {
        let get = template(
            json!({"method": "GET", "path": "/orders/{{id}}/items?page={{page}}&q={{q}}"}),
            json!({"id": {"type": "text"}, "page": {"type": "integer", "max": 50}, "q": {"type": "text"}}),
        );
        get.check("http").unwrap();
        assert!(get.reads_only("http"));
        let run = |path: &str| get.matches("http", &json!({"method": "GET", "path": path}));
        assert!(run("/orders/a-7/items?page=2&q=caf%C3%A9+x"));
        for path in [
            "/orders/a/../users/items?page=2&q=x",
            "/orders/../items?page=2&q=x",
            "/orders/a/b/items?page=2&q=x",
            "/orders/a%2Fb/items?page=2&q=x",
            "/orders/a/items?page=51&q=x",
            "/orders/a/items?page=2&q=x&admin=1",
            "/orders/a/items?page=2&q=x#y",
            "/orders/a/items?page=2&q=x%0d%0aHost:y",
            "/orders/a?x=/items?page=2&q=x",
        ] {
            assert!(!run(path), "{path}");
        }
        assert!(!get.matches(
            "http",
            &json!({"method": "DELETE", "path": "/orders/a/items?page=2&q=x"})
        ));
        assert!(!get.matches(
            "http",
            &json!({"method": "GET", "path": "/orders/a/items?page=2&q=x", "headers": {"x": "y"}})
        ));

        let find = template(
            json!({"command": {"find": "orders", "filter": {"buyer": "{{buyer}}", "kind": {"$in": "{{kinds}}"}}, "limit": 10}}),
            json!({"buyer": {"type": "text"}, "kinds": {"type": "integer", "max_items": 2}}),
        );
        find.check("mongo").unwrap();
        let run = |buyer: Value, kinds: Value| {
            find.matches("mongo", &json!({"command": {"find": "orders", "filter": {"buyer": buyer, "kind": {"$in": kinds}}, "limit": 10}}))
        };
        assert!(run(json!("Ana \"x\""), json!([1, 2])));
        assert!(!run(json!({"$ne": null}), json!([1])));
        assert!(!run(json!("$password"), json!([1])));
        assert!(!run(json!("Ana"), json!([1, 2, 3])));

        let redis = template(
            json!({"args": ["GET", "user:{{id}}"]}),
            json!({"id": {"type": "text"}}),
        );
        redis.check("redis").unwrap();
        assert!(redis.matches("redis", &json!({"args": ["GET", "user:42"]})));
        assert!(!redis.matches("redis", &json!({"args": ["DEL", "user:42"]})));
        assert!(!redis.matches("redis", &json!({"args": ["GET", "user:42", "x"]})));
    }

    #[test]
    fn unsafe_patterns_are_refused() {
        let text = json!({"x": {"type": "text"}});
        for (kind, command) in [
            ("redis", json!({"args": ["{{x}}", "a"]})),
            ("http", json!({"method": "{{x}}", "path": "/"})),
            ("http", json!({"method": "GET", "path": "{{x}}"})),
            (
                "http",
                json!({"method": "GET", "path": "/", "headers": {"a": "{{x}}"}}),
            ),
            (
                "mongo",
                json!({"command": {"find": "t", "filter": {"$where": "{{x}}"}}}),
            ),
            (
                "sql_server",
                json!({"statement": "SELECT 1", "database": "{{x}}"}),
            ),
            ("sql_server", json!({"statement": "SELECT 1; SELECT {{x}}"})),
            ("sql_server", json!({"statement": "SELECT [{{x}}] FROM t"})),
            ("sql_server", json!({"statement": "SELECT {{x}} -- note"})),
            ("sql_server", json!({"statement": "SELECT {{x}}, {{x}}"})),
            ("sql_server", json!({"statement": "SELECT 1"})),
            ("memcached", json!({"command": "{{x}} a"})),
            ("grpc", json!({"method": "/a", "message_base64": "{{x}}"})),
        ] {
            assert!(
                template(command.clone(), text.clone()).check(kind).is_err(),
                "{kind}: {command}"
            );
        }
        let list = template(
            json!({"statement": "SELECT f({{x}})"}),
            json!({"x": {"type": "integer", "max_items": 5}}),
        );
        assert!(list.check("postgres").is_err());
    }

    #[test]
    fn single_table_selects() {
        let any = Pattern::SingleTableSelect {
            tables: vec![],
            max_rows: 100,
            database: None,
        };
        any.check("sql_server").unwrap();
        let run = |kind: &str, sql: &str| any.matches(kind, &json!({ "statement": sql }));
        for sql in [
            "SELECT TOP 10 * FROM dbo.Orders",
            "select top (100) o.id, [full name] as n from Orders as o with (nolock) where o.id in (1,2) and (day between '2026-01-01' and '2026-02-01' or x is not null) and not y like 'a%' order by o.id desc;",
            "SELECT COUNT(*) AS n, MAX(id) FROM Orders WHERE a <> 1",
            "SELECT id FROM Orders ORDER BY id OFFSET 10 ROWS FETCH NEXT 50 ROWS ONLY",
        ] {
            assert!(run("sql_server", sql), "{sql}");
        }
        assert!(run(
            "postgres",
            "SELECT a FROM t WHERE b = true ORDER BY 1 LIMIT 5 OFFSET 10"
        ));
        for sql in [
            "SELECT * FROM Orders",
            "SELECT TOP 101 * FROM Orders",
            "SELECT TOP 10 PERCENT * FROM Orders",
            "SELECT TOP 10 kind, COUNT(*) FROM Orders, Users GROUP BY kind",
            "SELECT kind, COUNT(*) FROM Orders GROUP BY kind",
            "SELECT TOP 1 * FROM Orders o JOIN Users u ON 1 = 1",
            "SELECT TOP 1 * FROM Orders WHERE id = (SELECT 1)",
            "SELECT TOP 1 * FROM Orders WHERE id = dbo.f(1)",
            "SELECT TOP 1 * INTO x FROM Orders",
            "SELECT TOP 1 * FROM Orders UNION SELECT * FROM Users",
            "SELECT TOP 1 * FROM Orders SHUTDOWN",
            "SELECT TOP 1 * FROM Orders WHERE a = 1 SHUTDOWN",
            "SELECT TOP 1 * FROM Orders ORDER BY a SHUTDOWN",
            "SELECT TOP 1 * FROM Orders; DELETE FROM Orders",
            "SELECT TOP 1 * FROM sys.sql_logins",
            "SELECT TOP 1 * FROM hr.dbo.People",
            "SELECT TOP 1 xp_cmdshell('x') FROM Orders",
            "SELECT TOP 1 @@version FROM Orders",
            "DELETE FROM Orders",
        ] {
            assert!(!run("sql_server", sql), "{sql}");
        }
        assert!(!run("postgres", "SELECT * FROM pg_shadow LIMIT 1"));
        assert!(!run("postgres", "SELECT * FROM t LIMIT 1 FOR UPDATE"));
        assert!(!run(
            "mysql",
            "SELECT * FROM t LIMIT 1 INTO OUTFILE '/tmp/x'"
        ));

        let listed = Pattern::SingleTableSelect {
            tables: vec!["dbo.Orders".into()],
            max_rows: 100,
            database: Some("shop".into()),
        };
        let run = |sql: &str, database: &str| {
            listed.matches(
                "sql_server",
                &json!({"statement": sql, "database": database}),
            )
        };
        assert!(run("SELECT TOP 1 * FROM [DBO].orders", "shop"));
        assert!(!run("SELECT TOP 1 * FROM dbo.Orders", "hr"));
        assert!(!run("SELECT TOP 1 * FROM Orders", "shop"));
        assert!(!run("SELECT TOP 1 * FROM dbo.Users", "shop"));
    }
}
