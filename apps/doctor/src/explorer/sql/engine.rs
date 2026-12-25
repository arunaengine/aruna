//! Runs SQLite over the keyspaces: each is a virtual table that reads the stored rows on demand.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// SQLite calls virtual tables through C structs, so rusqlite makes their traits unsafe.
#![allow(unsafe_code)]

use std::borrow::Cow;
use std::ffi::{CStr, CString, c_int};
use std::ops::Bound;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::types::{Value, ValueRef};
use rusqlite::vtab::{
    Context, CreateVTab, Filters, IndexConstraintOp, IndexInfo, Module, VTab, VTabConnection,
    VTabCursor, VTabKind, sqlite3_vtab, sqlite3_vtab_cursor,
};
use rusqlite::{Connection, Error};

use super::tables::{StoredRow, Table, VIEWS, key_ranges, list_tables, quoted};
use crate::explorer::ExplorerError;
use crate::explorer::reader::{KeyRange, Reader, StoredPairs};

const MODULE_NAME: &CStr = c"keyspace";
/// Rows assumed in a table that is read whole.
const SCAN_ROWS: i64 = 1_000_000;

/// An SQLite connection in memory whose tables are the keyspaces of one database.
pub(super) struct Engine {
    pub(super) connection: Connection,
    pub(super) source: Arc<Source>,
}

impl Engine {
    /// Creates the tables and views, then refuses every statement that is not a read.
    pub(super) fn open(reader: Reader) -> Result<Self, ExplorerError> {
        const MODULE: Module<KeyspaceTable> = Module::read_only_module();
        let tables = list_tables(&reader).into_iter().map(Arc::new);
        let source = Arc::new(Source {
            tables: tables.collect(),
            reader,
        });
        let mut connection = Connection::open_in_memory()?;
        // The source only reads, so a caught panic leaves nothing half changed.
        let shared = AssertUnwindSafe(source.clone());
        connection.create_module(MODULE_NAME, &MODULE, Some(shared))?;
        connection.execute_batch(
            "BEGIN; CREATE TABLE tables \
             (name TEXT, stored NUMERIC, raw_value TEXT, hidden_reason TEXT);",
        )?;
        for table in &source.tables {
            let name = quoted(&table.name);
            connection.execute_batch(&format!("CREATE VIRTUAL TABLE {name} USING keyspace"))?;
            let raw = table.hidden.map_or("shown", |_| "hidden");
            connection.execute(
                "INSERT INTO tables VALUES (?1, ?2, ?3, ?4)",
                (&table.name, table.stored, raw, table.hidden),
            )?;
        }
        for view in VIEWS {
            connection.execute_batch(&view.create_sql())?;
        }
        connection.execute_batch("COMMIT")?;
        connection.authorizer(Some(allow_reads))?;
        Ok(Self { connection, source })
    }
}

/// The database and its tables, shared by every virtual table.
pub(super) struct Source {
    pub(super) reader: Reader,
    pub(super) tables: Vec<Arc<Table>>,
}

impl Source {
    pub(super) fn table(&self, name: &str) -> Option<&Arc<Table>> {
        self.tables.iter().find(|table| table.name == name)
    }
}

/// Also keeps a query from other files: `ATTACH` and `VACUUM INTO` are refused.
fn allow_reads(context: AuthContext<'_>) -> Authorization {
    match context.action {
        AuthAction::Select
        | AuthAction::Read { .. }
        | AuthAction::Function { .. }
        | AuthAction::Recursive => Authorization::Allow,
        AuthAction::Pragma {
            pragma_name: "table_info" | "table_xinfo" | "table_list",
            ..
        } => Authorization::Allow,
        _ => Authorization::Deny,
    }
}

/// The part of a table one scan reads, told from planning to reading as a number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Plan {
    Scan,
    /// The seek at this position of the table, with one argument per column.
    Seek(usize),
    /// `key = ?`
    Key,
    /// `key_hex = ?`
    KeyHex,
    /// `key_hex` from the first argument on.
    From,
    /// `key_hex` up to the first argument.
    Until,
    /// `key_hex` between two arguments.
    Between,
}

impl Plan {
    const FIXED: [Self; 6] = [
        Self::Scan,
        Self::Key,
        Self::KeyHex,
        Self::From,
        Self::Until,
        Self::Between,
    ];

    fn number(self) -> c_int {
        let number = match self {
            Self::Seek(at) => Self::FIXED.len() + at,
            fixed => (Self::FIXED.iter().position(|plan| *plan == fixed)).unwrap_or(0),
        };
        c_int::try_from(number).unwrap_or(0)
    }

    fn of_number(number: c_int) -> Self {
        let number = usize::try_from(number).unwrap_or(0);
        let seek = || Self::Seek(number - Self::FIXED.len());
        Self::FIXED.get(number).copied().unwrap_or_else(seek)
    }

    fn rows(self, table: &Table) -> i64 {
        match self {
            Self::Scan => SCAN_ROWS,
            Self::Seek(at) => table.seeks()[at].rows,
            Self::Key | Self::KeyHex => 1,
            Self::Between => SCAN_ROWS / 20,
            Self::From | Self::Until => SCAN_ROWS / 4,
        }
    }
}

#[repr(C)]
struct KeyspaceTable {
    base: sqlite3_vtab,
    source: Arc<Source>,
    table: Arc<Table>,
}

impl KeyspaceTable {
    /// The usable filters the reader can turn into a key range: column, constraint, operator.
    fn filters(&self, info: &IndexInfo) -> Vec<(usize, usize, IndexConstraintOp)> {
        let usable = info.constraints().enumerate().filter_map(|(at, filter)| {
            let column = usize::try_from(filter.column()).ok()?;
            filter.is_usable().then(|| (column, at, filter.operator()))
        });
        // A filter with another collation matches more texts than the exact key.
        let exact =
            usable.filter(|(_, at, _)| info.collation(*at).is_ok_and(|name| name == "BINARY"));
        exact.collect()
    }

    /// The narrowest plan for `filters`, with the constraint each argument comes from.
    fn plan(&self, filters: &[(usize, usize, IndexConstraintOp)]) -> (Plan, Vec<usize>) {
        use IndexConstraintOp::{
            SQLITE_INDEX_CONSTRAINT_EQ as Equal, SQLITE_INDEX_CONSTRAINT_GE as AtLeast,
            SQLITE_INDEX_CONSTRAINT_GT as Above, SQLITE_INDEX_CONSTRAINT_LE as AtMost,
            SQLITE_INDEX_CONSTRAINT_LT as Below,
        };
        let find = |name: &str, wanted: &[IndexConstraintOp]| {
            let column = self.table.position(name)?;
            let mut found = (filters.iter())
                .filter(|(at, _, operator)| *at == column && wanted.contains(operator));
            found.next().map(|(_, constraint, _)| *constraint)
        };
        if let Some(at) = find("key_hex", &[Equal]) {
            return (Plan::KeyHex, vec![at]);
        }
        for (position, seek) in self.table.seeks().iter().enumerate() {
            let columns = seek.columns.iter().map(|name| find(name, &[Equal]));
            if let Some(arguments) = columns.collect() {
                return (Plan::Seek(position), arguments);
            }
        }
        if let Some(at) = find("key", &[Equal]) {
            return (Plan::Key, vec![at]);
        }
        let start = find("key_hex", &[AtLeast, Above]);
        let end = find("key_hex", &[AtMost, Below]);
        match (start, end) {
            (Some(start), Some(end)) => (Plan::Between, vec![start, end]),
            (Some(start), None) => (Plan::From, vec![start]),
            (None, Some(end)) => (Plan::Until, vec![end]),
            (None, None) => (Plan::Scan, Vec::new()),
        }
    }
}

// SAFETY: only `base` holds raw pointers, and SQLite uses it through the owning connection alone.
unsafe impl Send for KeyspaceTable {}

// SAFETY: the struct is `repr(C)` and starts with the `sqlite3_vtab` base SQLite expects.
unsafe impl VTab for KeyspaceTable {
    type Aux = AssertUnwindSafe<Arc<Source>>;
    type Cursor<'a> = RowCursor;

    fn connect(
        _db: &mut VTabConnection,
        aux: Option<&Self::Aux>,
        _module: &str,
        _database: &str,
        name: &str,
        _args: &[&str],
    ) -> rusqlite::Result<(Cow<'static, CStr>, Self)> {
        let found = aux.and_then(|source| Some((source.0.clone(), source.table(name)?.clone())));
        let (source, table) =
            found.ok_or_else(|| Error::ModuleError(format!("no keyspace {name}")))?;
        let columns = table.columns().map(|column| {
            let hidden = if column.detail { " HIDDEN" } else { "" };
            format!("{} {}{hidden}", quoted(column.name), column.kind.sql_name())
        });
        let columns: Vec<_> = columns.collect();
        // SQLite tells the matches of an `OR` apart by this key.
        let declared = CString::new(format!(
            "CREATE TABLE keyspace ({}, PRIMARY KEY (key_hex)) WITHOUT ROWID",
            columns.join(", ")
        ))?;
        let base = sqlite3_vtab::default();
        Ok((
            Cow::Owned(declared),
            Self {
                base,
                source,
                table,
            },
        ))
    }

    fn best_index(&self, info: &mut IndexInfo) -> rusqlite::Result<bool> {
        let (plan, arguments) = self.plan(&self.filters(info));
        for (constraint, position) in arguments.into_iter().zip(1..) {
            // SQLite checks the filter again, since a range can hold more rows than match.
            info.constraint_usage(constraint).set_argv_index(position);
        }
        let rows = plan.rows(&self.table);
        info.set_idx_num(plan.number());
        info.set_estimated_rows(rows);
        // Each row counts as work, and so does the seek itself.
        info.set_estimated_cost(rows as f64 + 10.0);
        Ok(true)
    }

    fn open(&self) -> rusqlite::Result<RowCursor> {
        Ok(RowCursor {
            base: sqlite3_vtab_cursor::default(),
            source: self.source.clone(),
            table: self.table.clone(),
            pairs: Box::new(std::iter::empty()),
            row: None,
        })
    }
}

impl CreateVTab for KeyspaceTable {
    const KIND: VTabKind = VTabKind::Default;
}

#[repr(C)]
struct RowCursor {
    base: sqlite3_vtab_cursor,
    source: Arc<Source>,
    table: Arc<Table>,
    pairs: StoredPairs,
    row: Option<StoredRow>,
}

impl RowCursor {
    /// The rows of a plan. An argument that is no text, or names no key, reads the whole table.
    fn pairs(&self, plan: Plan, arguments: &[&str]) -> Result<StoredPairs, ExplorerError> {
        let read = |range| self.source.reader.pairs(&self.table.name, range);
        let range = match (plan, arguments) {
            (Plan::Seek(at), names) => (self.table.seeks().get(at))
                .filter(|seek| seek.columns.len() == names.len())
                .and_then(|seek| (seek.range)(names)),
            (Plan::KeyHex, [hex]) => hex::decode(hex).ok().map(KeyRange::exact),
            (Plan::From, [start]) => Some(hex_range(Some(start), None)),
            (Plan::Until, [end]) => Some(hex_range(None, Some(end))),
            (Plan::Between, [start, end]) => Some(hex_range(Some(start), Some(end))),
            (Plan::Key, [key]) => {
                let ranges = key_ranges(key).into_iter();
                let found = ranges.map(|range| read(range)?.next().transpose());
                let found: Vec<_> = found.filter_map(Result::transpose).collect();
                if !found.is_empty() {
                    return Ok(Box::new(found.into_iter()));
                }
                None
            }
            _ => None,
        };
        read(range.unwrap_or_else(KeyRange::all))
    }
}

// SAFETY: the struct is `repr(C)` and starts with the `sqlite3_vtab_cursor` base.
unsafe impl VTabCursor for RowCursor {
    fn filter(
        &mut self,
        number: c_int,
        _text: Option<&CStr>,
        arguments: &Filters<'_>,
    ) -> rusqlite::Result<()> {
        // No comparison with NULL holds, so a join on an empty cell reads nothing.
        if (arguments.iter()).any(|argument| matches!(argument, ValueRef::Null)) {
            (self.pairs, self.row) = (Box::new(std::iter::empty()), None);
            return Ok(());
        }
        let texts = arguments.iter().map(|argument| match argument {
            ValueRef::Text(text) => std::str::from_utf8(text).ok(),
            _ => None,
        });
        let texts: Option<Vec<&str>> = texts.collect();
        let plan = texts
            .as_ref()
            .map_or(Plan::Scan, |_| Plan::of_number(number));
        self.pairs = (self.pairs(plan, &texts.unwrap_or_default())).map_err(module_error)?;
        self.next()
    }

    fn next(&mut self) -> rusqlite::Result<()> {
        let pair = self.pairs.next().transpose().map_err(module_error)?;
        self.row = pair.map(StoredRow::new);
        Ok(())
    }

    fn eof(&self) -> bool {
        self.row.is_none()
    }

    fn column(&self, context: &mut Context, index: c_int) -> rusqlite::Result<()> {
        let cell = (self.row.as_ref())
            .zip(usize::try_from(index).ok())
            .map(|(row, index)| row.cell(&self.table, index));
        context.set_result(cell.unwrap_or(Value::Null))
    }

    /// The tables have no row number, so SQLite never asks for one.
    fn rowid(&self) -> rusqlite::Result<i64> {
        Ok(0)
    }
}

/// The keys whose hex text lies between two texts. Each bound is cut to whole lowercase bytes,
/// which can only widen the range.
fn hex_range(start: Option<&str>, end: Option<&str>) -> KeyRange {
    let bytes = |text: &str| {
        let digit = |part: char| part.is_ascii_digit() || ('a'..='f').contains(&part);
        let length = text.find(|part| !digit(part)).unwrap_or(text.len());
        hex::decode(&text[..length - length % 2]).unwrap_or_default()
    };
    KeyRange {
        start: start.map_or(Bound::Unbounded, |start| Bound::Included(bytes(start))),
        end: end.map_or(Bound::Unbounded, |end| KeyRange::prefix(bytes(end)).end),
    }
}

fn module_error(error: ExplorerError) -> Error {
    Error::ModuleError(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_numbers_return() {
        for plan in Plan::FIXED
            .into_iter()
            .chain([Plan::Seek(0), Plan::Seek(3)])
        {
            assert_eq!(Plan::of_number(plan.number()), plan);
        }
    }

    #[test]
    fn hex_bounds_widen() {
        let range = hex_range(Some("01a"), Some("02ffz"));
        assert_eq!(range.start, Bound::Included(vec![1]));
        assert_eq!(range.end, Bound::Excluded(vec![3]));
        let open = hex_range(None, Some("G"));
        assert_eq!(open.end, Bound::Unbounded);
    }
}
