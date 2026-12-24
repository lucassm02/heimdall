//! Lookups of tables, columns and types with commands Heimdall writes itself. The agent only
//! picks names, which travel as quoted literals, so an operator can allow every lookup at once.
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lookup {
    pub connection_id: String,
    /// Multi-database connections: the database to look in.
    database: Option<String>,
    /// Columns of this table (`table` or `schema.table`).
    table: Option<String>,
    /// Tables and columns whose name contains this text.
    search: Option<String>,
}

/// Rows a listing returns; a larger catalogue needs `search`.
const LIMIT: usize = 5_000;

/// Kinds this lookup knows how to describe.
pub fn supported(kind: &str) -> bool {
    let lookup = Lookup {
        connection_id: String::new(),
        database: None,
        table: None,
        search: None,
    };
    lookup.command(kind).is_some()
}

/// A name the agent sent. Backslashes are refused because MySQL reads them as an escape.
fn name(value: &str) -> Option<String> {
    let value = value.trim();
    (!value.is_empty()
        && value.chars().count() <= 128
        && !value.chars().any(|c| c.is_control() || c == '\\'))
    .then(|| value.to_owned())
}

fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// `schema.table`, with or without the quotes of any dialect.
fn split(table: &str) -> (Option<String>, String) {
    let bare = |part: &str| {
        part.trim()
            .trim_matches(|c| matches!(c, '[' | ']' | '"' | '`'))
            .to_owned()
    };
    match table.rsplit_once('.') {
        Some((schema, table)) => (Some(bare(schema)), bare(table)),
        None => (None, bare(table)),
    }
}

impl Lookup {
    pub fn purpose(&self) -> String {
        let text = match (&self.table, &self.search) {
            (Some(table), _) => format!("Structure lookup: columns and types of {table}"),
            (None, Some(search)) => {
                format!("Structure lookup: tables and columns named like {search}")
            }
            (None, None) => "Structure lookup: list the tables".to_owned(),
        };
        // `requests.purpose` holds 200 bytes.
        let mut cut = text.len().min(200);
        while !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text[..cut].to_owned()
    }

    /// The command for this kind of connection; `None` when the kind has no catalogue to read
    /// or a name cannot be used safely.
    pub fn command(&self, kind: &str) -> Option<Value> {
        let database = self.database.as_deref().map(name);
        let table = self.table.as_deref().map(name);
        let search = self.search.as_deref().map(name);
        if [&database, &table, &search]
            .into_iter()
            .any(|value| matches!(value, Some(None)))
        {
            return None;
        }
        let (table, search) = (table.flatten(), search.flatten());
        let mut command = match kind {
            "mongo" => {
                let filter = match (&table, &search) {
                    (Some(table), _) => json!({ "name": table }),
                    (None, Some(search)) => {
                        // Letters, digits and separators only: the text goes into a regex.
                        if !search
                            .chars()
                            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | ' '))
                        {
                            return None;
                        }
                        json!({ "name": {"$regex": search, "$options": "i"} })
                    }
                    (None, None) => json!({}),
                };
                json!({"command": {"listCollections": 1, "filter": filter}})
            }
            "elasticsearch" | "opensearch" => {
                let index = table.or(search.map(|text| format!("*{text}*")));
                if index.as_deref().is_some_and(|index| {
                    index.starts_with(['_', '.'])
                        || !index.chars().all(|c| {
                            c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '*')
                        })
                }) {
                    return None;
                }
                let path = index.map_or_else(
                    || "/_cat/indices?format=json&h=index,docs.count,store.size".to_owned(),
                    |index| format!("/{index}/_mapping"),
                );
                return self
                    .database
                    .is_none()
                    .then(|| json!({"method": "GET", "path": path}));
            }
            _ => json!({ "statement": sql(kind, table.as_deref(), search.as_deref())? }),
        };
        if let Some(database) = database.flatten() {
            if matches!(kind, "oracle" | "sqlite" | "cassandra") {
                return None;
            }
            command["database"] = json!(database);
        }
        Some(command)
    }
}

fn sql(kind: &str, table: Option<&str>, search: Option<&str>) -> Option<String> {
    let (schema, table) = match table.map(split) {
        Some((schema, table)) => (schema, Some(table)),
        None => (None, None),
    };
    let like = |text: &str| literal(&format!("%{text}%"));
    Some(match kind {
        "postgres" | "sql_server" | "mysql" | "mariadb" => {
            let (top, limit) = if kind == "sql_server" {
                (format!("TOP {LIMIT} "), String::new())
            } else {
                (String::new(), format!(" LIMIT {LIMIT}"))
            };
            // MySQL returns these names in upper case unless they get an alias.
            let columns = "TABLE_SCHEMA AS table_schema, TABLE_NAME AS table_name";
            let own = match kind {
                "postgres" => "TABLE_SCHEMA NOT IN ('pg_catalog', 'information_schema')",
                "sql_server" => "1 = 1",
                _ => "TABLE_SCHEMA NOT IN ('information_schema', 'performance_schema', 'mysql', 'sys')",
            };
            let like_word = if kind == "postgres" { "ILIKE" } else { "LIKE" };
            let details = "COLUMN_NAME AS column_name, DATA_TYPE AS data_type, CHARACTER_MAXIMUM_LENGTH AS max_length, IS_NULLABLE AS is_nullable, COLUMN_DEFAULT AS column_default";
            match (table, search) {
                (Some(table), _) => {
                    let schema = schema.map_or(String::new(), |schema| {
                        format!(" AND TABLE_SCHEMA = {}", literal(&schema))
                    });
                    format!("SELECT {top}{columns}, {details} FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = {}{schema} ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION{limit}", literal(&table))
                }
                (None, Some(text)) => format!("SELECT {top}{columns}, {details} FROM INFORMATION_SCHEMA.COLUMNS WHERE {own} AND (TABLE_NAME {like_word} {0} OR COLUMN_NAME {like_word} {0}) ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION{limit}", like(text)),
                (None, None) => format!("SELECT {top}{columns}, TABLE_TYPE AS table_type FROM INFORMATION_SCHEMA.TABLES WHERE {own} ORDER BY TABLE_SCHEMA, TABLE_NAME{limit}"),
            }
        }
        "oracle" => {
            let columns = "SELECT OWNER, TABLE_NAME, COLUMN_NAME, DATA_TYPE, DATA_LENGTH, NULLABLE FROM ALL_TAB_COLUMNS";
            let own = "OWNER NOT IN ('SYS', 'SYSTEM', 'XDB', 'MDSYS', 'CTXSYS', 'WMSYS', 'OUTLN')";
            match (table, search) {
                (Some(table), _) => {
                    let schema = schema.map_or(String::new(), |schema| {
                        format!(" AND OWNER = UPPER({})", literal(&schema))
                    });
                    format!("{columns} WHERE TABLE_NAME = UPPER({}){schema} ORDER BY OWNER, TABLE_NAME, COLUMN_ID", literal(&table))
                }
                (None, Some(text)) => format!("SELECT * FROM ({columns} WHERE {own} AND (TABLE_NAME LIKE UPPER({0}) OR COLUMN_NAME LIKE UPPER({0})) ORDER BY OWNER, TABLE_NAME, COLUMN_ID) WHERE ROWNUM <= {LIMIT}", like(text)),
                (None, None) => format!("SELECT * FROM (SELECT OWNER, TABLE_NAME FROM ALL_TABLES WHERE {own} ORDER BY OWNER, TABLE_NAME) WHERE ROWNUM <= {LIMIT}"),
            }
        }
        "sqlite" => {
            let columns = "SELECT m.name AS table_name, p.name AS column_name, p.type AS data_type, p.\"notnull\" AS not_null, p.pk AS primary_key FROM sqlite_master m JOIN pragma_table_info(m.name) p WHERE m.type IN ('table', 'view') AND m.name NOT LIKE 'sqlite_%'";
            match (table, search) {
                (Some(table), _) => format!("{columns} AND m.name = {} COLLATE NOCASE ORDER BY p.cid", literal(&table)),
                (None, Some(text)) => format!("{columns} AND (m.name LIKE {0} OR p.name LIKE {0}) ORDER BY m.name, p.cid LIMIT {LIMIT}", like(text)),
                (None, None) => format!("SELECT name AS table_name, type AS table_type FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%' ORDER BY name LIMIT {LIMIT}"),
            }
        }
        "cassandra" => match (schema, table, search) {
            (Some(keyspace), Some(table), _) => format!("SELECT keyspace_name, table_name, column_name, type, kind FROM system_schema.columns WHERE keyspace_name = {} AND table_name = {}", literal(&keyspace), literal(&table)),
            // CQL cannot search text, and a table is only unique inside its keyspace.
            (None, None, None) => format!("SELECT keyspace_name, table_name FROM system_schema.tables LIMIT {LIMIT}"),
            _ => return None,
        },
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lookup(table: Option<&str>, search: Option<&str>) -> Lookup {
        Lookup {
            connection_id: "c".into(),
            database: None,
            table: table.map(str::to_owned),
            search: search.map(str::to_owned),
        }
    }

    #[test]
    fn names_stay_inside_their_literals() {
        let attack = "x'; DROP TABLE t; --";
        for kind in ["postgres", "sql_server", "mysql", "oracle", "sqlite"] {
            for asked in [lookup(Some(attack), None), lookup(None, Some(attack))] {
                let command = asked.command(kind).unwrap();
                let statement = command["statement"].as_str().unwrap();
                assert!(statement.contains("x''; DROP TABLE t; --"), "{statement}");
                assert!(!statement.contains("x'; DROP"), "{statement}");
            }
        }
        assert!(lookup(Some("a\\"), None).command("mysql").is_none());
        assert!(lookup(Some("_all/_search"), None)
            .command("elasticsearch")
            .is_none());
        assert!(lookup(None, Some(".*")).command("mongo").is_none());
        assert!(lookup(None, None).command("redis").is_none());
    }

    #[test]
    fn sqlite_lookups_run() {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE orders(id INTEGER PRIMARY KEY, buyer TEXT NOT NULL)")
            .unwrap();
        for (asked, rows) in [
            (lookup(None, None), 1),
            (lookup(Some("main.[Orders]"), None), 2),
            (lookup(None, Some("buy")), 1),
        ] {
            let command = asked.command("sqlite").unwrap();
            let mut statement = db.prepare(command["statement"].as_str().unwrap()).unwrap();
            let count = statement.query_map([], |_| Ok(())).unwrap().count();
            assert_eq!(count, rows, "{command}");
        }
    }
}
