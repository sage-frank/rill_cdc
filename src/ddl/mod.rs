//! DDL 语句解析：去注释、拆多语句、提取 ddl_type 与表名。
//! 只用于输出事件与刷新元数据；原始 SQL 始终原样保留在事件里。

pub mod decide;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlParse {
    pub ddl_type: String,
    pub schema: Option<String>,
    pub table: Option<String>,
    /// RENAME TABLE 的旧表名（含库名），用于刷新时移除旧表元数据。
    pub old_table: Option<(Option<String>, String)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LexState {
    Normal,
    SingleQuote,
    DoubleQuote,
    Backtick,
    BlockComment,
    LineComment,
}

/// 移除 SQL 中的注释（保留字符串/反引号内的内容，保留换行以便行注释边界）。
pub fn strip_comments(sql: &str) -> String {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len());
    let mut state = LexState::Normal;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match state {
            LexState::Normal => {
                if c == '\'' {
                    state = LexState::SingleQuote;
                    out.push(c);
                } else if c == '"' {
                    state = LexState::DoubleQuote;
                    out.push(c);
                } else if c == '`' {
                    state = LexState::Backtick;
                    out.push(c);
                } else if c == '/' && i + 1 < chars.len() && chars[i + 1] == '*' {
                    state = LexState::BlockComment;
                    i += 1;
                } else if c == '-'
                    && i + 2 < chars.len()
                    && chars[i + 1] == '-'
                    && chars[i + 2].is_whitespace()
                {
                    state = LexState::LineComment;
                    i += 2;
                } else if c == '#' {
                    state = LexState::LineComment;
                } else {
                    out.push(c);
                }
            }
            LexState::SingleQuote | LexState::DoubleQuote | LexState::Backtick => {
                out.push(c);
                let quote = match state {
                    LexState::SingleQuote => '\'',
                    LexState::DoubleQuote => '"',
                    _ => '`',
                };
                if c == '\\' && i + 1 < chars.len() {
                    i += 1;
                    out.push(chars[i]);
                } else if c == quote {
                    state = LexState::Normal;
                }
            }
            LexState::BlockComment => {
                if c == '*' && i + 1 < chars.len() && chars[i + 1] == '/' {
                    i += 1;
                    state = LexState::Normal;
                }
            }
            LexState::LineComment => {
                if c == '\n' {
                    out.push('\n');
                    state = LexState::Normal;
                }
            }
        }
        i += 1;
    }
    out
}

/// 按分号拆分语句，忽略字符串/反引号/注释内的分号。空语句被丢弃。
pub fn split_statements(sql: &str) -> Vec<String> {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = Vec::new();
    let mut current = String::new();
    let mut state = LexState::Normal;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match state {
            LexState::Normal => {
                if c == '\'' {
                    state = LexState::SingleQuote;
                    current.push(c);
                } else if c == '"' {
                    state = LexState::DoubleQuote;
                    current.push(c);
                } else if c == '`' {
                    state = LexState::Backtick;
                    current.push(c);
                } else if c == '/' && i + 1 < chars.len() && chars[i + 1] == '*' {
                    state = LexState::BlockComment;
                    current.push(c);
                    i += 1;
                    current.push(chars[i]);
                } else if c == '-'
                    && i + 2 < chars.len()
                    && chars[i + 1] == '-'
                    && chars[i + 2].is_whitespace()
                {
                    state = LexState::LineComment;
                    current.push(c);
                    i += 1;
                    current.push(chars[i]);
                    i += 1;
                    current.push(chars[i]);
                } else if c == '#' {
                    state = LexState::LineComment;
                    current.push(c);
                } else if c == ';' {
                    if !current.trim().is_empty() {
                        out.push(std::mem::take(&mut current));
                    }
                } else {
                    current.push(c);
                }
            }
            LexState::SingleQuote | LexState::DoubleQuote | LexState::Backtick => {
                current.push(c);
                let quote = match state {
                    LexState::SingleQuote => '\'',
                    LexState::DoubleQuote => '"',
                    _ => '`',
                };
                if c == '\\' && i + 1 < chars.len() {
                    i += 1;
                    current.push(chars[i]);
                } else if c == quote {
                    state = LexState::Normal;
                }
            }
            LexState::BlockComment => {
                current.push(c);
                if c == '*' && i + 1 < chars.len() && chars[i + 1] == '/' {
                    i += 1;
                    current.push(chars[i]);
                    state = LexState::Normal;
                }
            }
            LexState::LineComment => {
                current.push(c);
                if c == '\n' {
                    state = LexState::Normal;
                }
            }
        }
        i += 1;
    }
    if !current.trim().is_empty() {
        out.push(current);
    }
    out
}

/// 解析一个标识符 token，返回（原始 token，剩余部分）。支持反引号包裹。
fn parse_ident_token(input: &str) -> Option<(String, &str)> {
    let s = input.trim_start();
    if s.is_empty() {
        return None;
    }
    if s.starts_with('`') {
        let end = s[1..].find('`')? + 1;
        Some((s[..=end].to_string(), &s[end + 1..]))
    } else {
        let end = s
            .find(|c: char| c.is_whitespace() || c == '.' || c == ';' || c == '(' || c == ',')
            .unwrap_or(s.len());
        if end == 0 {
            None
        } else {
            Some((s[..end].to_string(), &s[end..]))
        }
    }
}

fn unquote(token: &str) -> String {
    token.trim_matches('`').to_string()
}

/// 解析 db.table 或 `db`.`table` 形式的表名。
fn parse_qualified_ident(input: &str) -> Option<(Option<String>, String)> {
    let (first, rest) = parse_ident_token(input)?;
    let after = rest.trim_start();
    if after.starts_with('.') {
        let (second, _) = parse_ident_token(&after[1..])?;
        Some((Some(unquote(&first)), unquote(&second)))
    } else {
        Some((None, unquote(&first)))
    }
}

/// 跳过 IF NOT EXISTS / IF EXISTS 前缀（大小写不敏感）。
fn skip_if_exists(input: &str) -> &str {
    let input = input.trim_start();
    let upper = input.to_ascii_uppercase();
    for prefix in ["IF NOT EXISTS ", "IF EXISTS "] {
        if upper.starts_with(prefix) {
            return &input[prefix.len()..];
        }
    }
    input
}

/// 在 cleaned SQL 中查找独立关键字 TABLE 之后的剩余内容。
fn after_keyword<'a>(sql: &'a str, keyword: &str) -> Option<&'a str> {
    let upper = sql.to_ascii_uppercase();
    let mut start = 0;
    while let Some(pos) = upper[start..].find(keyword) {
        let idx = start + pos;
        let before_ok = idx == 0
            || sql[..idx]
                .chars()
                .last()
                .map(|c| !c.is_ascii_alphanumeric() && c != '_')
                .unwrap_or(true);
        let end = idx + keyword.len();
        let after_ok = sql[end..]
            .chars()
            .next()
            .map(|c| c.is_whitespace() || c == '(')
            .unwrap_or(true);
        if before_ok && after_ok {
            return Some(&sql[end..]);
        }
        start = end;
    }
    None
}

/// 解析单条 DDL，返回类型与表名（库名优先取 SQL 中的限定名）。
pub fn parse_single_ddl(sql: &str) -> Option<DdlParse> {
    let cleaned = strip_comments(sql);
    let upper = cleaned.trim_start().to_ascii_uppercase();
    let ddl_type = if upper.starts_with("ALTER TABLE") {
        "alter_table"
    } else if upper.starts_with("CREATE TABLE") {
        "create_table"
    } else if upper.starts_with("DROP TABLE") {
        "drop_table"
    } else if upper.starts_with("RENAME TABLE") {
        "rename_table"
    } else if upper.starts_with("TRUNCATE TABLE") {
        "truncate_table"
    } else if upper.starts_with("CREATE INDEX") || upper.starts_with("DROP INDEX") {
        "index"
    } else {
        "unknown"
    };

    let Some(rest) = after_keyword(&cleaned, "TABLE") else {
        // CREATE/DROP INDEX 没有 TABLE 关键字，尝试解析 ON <table>。
        if ddl_type == "index" {
            if let Some(on_rest) = after_keyword(&cleaned, "ON") {
                let (schema, table) = parse_qualified_ident(skip_if_exists(on_rest))?;
                return Some(DdlParse {
                    ddl_type: ddl_type.into(),
                    schema,
                    table: Some(table),
                    old_table: None,
                });
            }
        }
        return Some(DdlParse {
            ddl_type: ddl_type.into(),
            schema: None,
            table: None,
            old_table: None,
        });
    };

    let rest = skip_if_exists(rest);
    let (schema, mut table) = parse_qualified_ident(rest)?;

    // RENAME TABLE old TO new：刷新新表元数据，同时记录旧表以便清理其元数据。
    if ddl_type == "rename_table" {
        if let Some(to_rest) = after_keyword(rest, "TO") {
            if let Some((new_schema, new_table)) = parse_qualified_ident(to_rest) {
                let old_table = Some((schema.clone(), table.clone()));
                table = new_table;
                return Some(DdlParse {
                    ddl_type: ddl_type.into(),
                    schema: new_schema.or(schema),
                    table: Some(table),
                    old_table,
                });
            }
        }
    }

    Some(DdlParse {
        ddl_type: ddl_type.into(),
        schema,
        table: Some(table),
        old_table: None,
    })
}

/// 解析整个 QueryEvent SQL：多语句时逐条解析，返回第一条可识别的 DDL。
/// 原始 SQL 由调用方原样输出，这里只服务于事件元数据和表过滤。
pub fn parse_ddl(sql: &str) -> Option<DdlParse> {
    for statement in split_statements(sql) {
        let cleaned = strip_comments(&statement);
        let trimmed = cleaned.trim();
        if trimmed.is_empty() {
            continue;
        }
        let upper = trimmed.to_ascii_uppercase();
        if ["ALTER", "CREATE", "DROP", "RENAME", "TRUNCATE"]
            .iter()
            .any(|k| upper.starts_with(k))
        {
            if let Some(parsed) = parse_single_ddl(trimmed) {
                return Some(parsed);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_block_and_line_comments() {
        let sql = "/* leading */ ALTER TABLE t_order -- inline\n ADD COLUMN c INT # tail";
        let cleaned = strip_comments(sql);
        assert_eq!(cleaned.trim(), "ALTER TABLE t_order \n ADD COLUMN c INT");
    }

    #[test]
    fn keeps_comment_markers_inside_strings() {
        let sql = "ALTER TABLE t_order ADD COLUMN c VARCHAR(32) DEFAULT '-- not comment'";
        assert_eq!(strip_comments(sql), sql);
    }

    #[test]
    fn splits_statements() {
        let sql = "ALTER TABLE t1 ADD a INT; ALTER TABLE t2 ADD b INT";
        let parts = split_statements(sql);
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].trim(), "ALTER TABLE t1 ADD a INT");
        assert_eq!(parts[1].trim(), "ALTER TABLE t2 ADD b INT");
    }

    #[test]
    fn if_not_exists_and_qualified_name() {
        let parsed = parse_ddl("CREATE TABLE IF NOT EXISTS `demo`.`t_order` (id INT)").unwrap();
        assert_eq!(parsed.ddl_type, "create_table");
        assert_eq!(parsed.schema.as_deref(), Some("demo"));
        assert_eq!(parsed.table.as_deref(), Some("t_order"));
    }

    #[test]
    fn rename_uses_new_table() {
        let parsed = parse_ddl("RENAME TABLE t_old TO t_new").unwrap();
        assert_eq!(parsed.ddl_type, "rename_table");
        assert_eq!(parsed.table.as_deref(), Some("t_new"));
    }

    #[test]
    fn multi_statement_picks_first_ddl() {
        let parsed = parse_ddl("SELECT 1; ALTER TABLE t_order ADD c INT; DROP TABLE t_x").unwrap();
        assert_eq!(parsed.ddl_type, "alter_table");
        assert_eq!(parsed.table.as_deref(), Some("t_order"));
    }

    #[test]
    fn unknown_ddl_keeps_type_without_table() {
        let parsed = parse_ddl("ALTER DATABASE demo CHARACTER SET utf8mb4").unwrap();
        assert_eq!(parsed.ddl_type, "unknown");
        assert_eq!(parsed.table, None);
    }
}
