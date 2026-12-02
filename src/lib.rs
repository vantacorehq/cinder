//! Cinder — crash-safe embedded SQL database.
//!
//! WAL with CRC32, memtable, sorted runs (SSTables), secondary indexes,
//! and multi-statement transactions. Pure Rust. Zero dependencies.
//!
//! # Quick start
//!
//! ```rust
//! use cinder::Database;
//!
//! let mut db = Database::open("data").unwrap();
//! db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT)").unwrap();
//! db.execute("CREATE INDEX idx_email ON users (email)").unwrap();
//! db.execute("INSERT INTO users VALUES (1, 'alice', 'a@x.com')").unwrap();
//! db.execute("INSERT INTO users VALUES (2, 'bob', 'b@x.com')").unwrap();
//!
//! let rows = db.query("SELECT id, name FROM users WHERE id = 1").unwrap();
//! assert_eq!(rows.len(), 1);
//! assert_eq!(rows[0][1], "alice");
//! ```

mod wal;
mod sstable;
mod catalog;
mod txn;
mod sql;

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

pub use catalog::{Column, ColumnType, IndexDef, Schema, Table};
pub use sql::{QueryResult, Row, Value};
pub use txn::TxnId;

use catalog::Catalog;
use sql::{parse, Statement};
use sstable::SSTable;
use txn::{Txn, TxnOp, TxnState};
use wal::{Wal, WalRecord};

/// Maximum rows kept in the memtable before an automatic flush.
const MEMTABLE_FLUSH_THRESHOLD: usize = 256;

/// Open or create a Cinder database at `path`.
pub struct Database {
    dir: PathBuf,
    wal: Wal,
    catalog: Catalog,
    /// Active memtables keyed by table name. Each is a BTreeMap of primary-key → row.
    memtables: BTreeMap<String, BTreeMap<String, Row>>,
    /// Keys deleted after the newest persisted run; retained until a safe checkpoint.
    tombstones: BTreeMap<String, HashSet<String>>,
    /// Immutable sorted runs on disk, newest first.
    runs: Vec<SSTable>,
    next_txn: u64,
    active: Option<Txn>,
}

impl Database {
    /// Open (or create) a database directory.
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let dir = path.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let wal_path = dir.join("cinder.wal");
        let mut wal = Wal::open(&wal_path)?;

        let catalog_path = dir.join("catalog.bin");
        let mut catalog = if catalog_path.exists() {
            Catalog::load(&catalog_path)?
        } else {
            Catalog::new()
        };

        // Replay only autocommit records and transactions with a durable
        // Commit marker. A crash halfway through a transaction must not expose
        // a prefix of its writes.
        let mut memtables: BTreeMap<String, BTreeMap<String, Row>> = BTreeMap::new();
        let mut tombstones: BTreeMap<String, HashSet<String>> = BTreeMap::new();
        let records = wal.recover()?;
        let next_txn = records
            .iter()
            .filter_map(|record| match record {
                WalRecord::Begin { txn_id }
                | WalRecord::Commit { txn_id }
                | WalRecord::Abort { txn_id } => Some(*txn_id),
                _ => None,
            })
            .max()
            .unwrap_or(0)
            .saturating_add(1)
            .max(1);
        let mut pending: Option<(u64, Vec<WalRecord>)> = None;
        for record in records {
            match record {
                WalRecord::Begin { txn_id } => {
                    // A nested begin means the previous transaction never
                    // committed; discard its buffered operations.
                    pending = Some((txn_id, Vec::new()));
                }
                WalRecord::Commit { txn_id } => {
                    if let Some((pending_id, operations)) = pending.take() {
                        if pending_id == txn_id {
                            for operation in operations {
                                apply_wal_record(&mut memtables, &mut tombstones, &mut catalog, &operation);
                            }
                        }
                    }
                }
                WalRecord::Abort { txn_id } => {
                    if pending.as_ref().is_some_and(|(pending_id, _)| *pending_id == txn_id) {
                        pending = None;
                    }
                }
                operation => {
                    if let Some((_, operations)) = pending.as_mut() {
                        operations.push(operation);
                    } else {
                        apply_wal_record(&mut memtables, &mut tombstones, &mut catalog, &operation);
                    }
                }
            }
        }

        // Load existing sorted runs (newest first by filename).
        let mut runs = Vec::new();
        let mut run_files: Vec<_> = fs::read_dir(&dir)?
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("run-")
                    && e.path().extension().map(|x| x == "sst").unwrap_or(false)
            })
            .collect();
        run_files.sort_by_key(|entry| std::cmp::Reverse(entry.file_name()));
        for entry in run_files {
            runs.push(SSTable::open(entry.path())?);
        }

        Ok(Self {
            dir,
            wal,
            catalog,
            memtables,
            tombstones,
            runs,
            next_txn,
            active: None,
        })
    }

    /// Whether a failed WAL rollback or sync has made this handle unsafe to write.
    ///
    /// Reopen the database to recover the WAL before attempting further writes.
    pub fn is_poisoned(&self) -> bool {
        self.wal.is_poisoned()
    }

    /// Execute a single SQL statement (DDL, DML, or transaction control).
    pub fn execute(&mut self, sql: &str) -> io::Result<usize> {
        let stmt = parse(sql).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        self.exec_stmt(stmt)
    }

    /// Run a SELECT and return the result rows.
    pub fn query(&mut self, sql: &str) -> io::Result<Vec<Row>> {
        let stmt = parse(sql).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        match stmt {
            Statement::Select { .. } => {
                let mut result = QueryResult::default();
                self.exec_select(stmt, &mut result)?;
                Ok(result.rows)
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "query() expects a SELECT statement",
            )),
        }
    }

    /// Begin a new transaction.
    pub fn begin(&mut self) -> io::Result<TxnId> {
        if self.active.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "transaction already active",
            ));
        }
        let id = self.next_txn;
        let next_id = id.checked_add(1).ok_or_else(|| {
            io::Error::other("transaction id space exhausted")
        })?;
        self.wal.append(&WalRecord::Begin { txn_id: id })?;
        self.next_txn = next_id;
        self.active = Some(Txn::new(id));
        Ok(TxnId(id))
    }

    fn write_transaction_records(
        &mut self,
        txn_id: u64,
        operations: &[TxnOp],
        include_begin: bool,
    ) -> io::Result<()> {
        if include_begin {
            self.wal.append(&WalRecord::Begin { txn_id })?;
        }
        for operation in operations {
            match operation {
                TxnOp::Put { table, pk, row } => self.wal.append(&WalRecord::Put {
                    table: table.clone(),
                    pk: pk.clone(),
                    row: row.clone(),
                })?,
                TxnOp::Delete { table, pk } => self.wal.append(&WalRecord::Delete {
                    table: table.clone(),
                    pk: pk.clone(),
                })?,
            }
        }
        self.wal.append(&WalRecord::Commit { txn_id })?;
        self.wal.sync()
    }

    fn apply_transaction_operations(&mut self, operations: &[TxnOp]) {
        for operation in operations {
            match operation {
                TxnOp::Put { table, pk, row } => {
                    self.tombstones.entry(table.clone()).or_default().remove(pk);
                    self.memtables
                        .entry(table.clone())
                        .or_default()
                        .insert(pk.clone(), row.clone());
                }
                TxnOp::Delete { table, pk } => {
                    if let Some(memtables) = self.memtables.get_mut(table) {
                        memtables.remove(pk);
                    }
                    self.tombstones.entry(table.clone()).or_default().insert(pk.clone());
                }
            }
        }
    }

    fn commit_autocommit_operations(&mut self, operations: Vec<TxnOp>) -> io::Result<()> {
        if operations.is_empty() {
            return Ok(());
        }
        let txn_id = self.next_txn;
        self.next_txn = txn_id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("transaction id space exhausted"))?;
        if let Err(error) = self.write_transaction_records(txn_id, &operations, true) {
            // If the failure was a validation/encoding error rather than an
            // I/O failure, close the durable Begin with Abort so later
            // autocommit records are not mistaken for part of this transaction.
            if !self.wal.is_poisoned()
                && self.wal.append(&WalRecord::Abort { txn_id }).is_err()
            {
                self.wal.poison();
            }
            return Err(error);
        }
        self.apply_transaction_operations(&operations);
        self.maybe_flush()
    }

    /// Commit the current transaction.
    pub fn commit(&mut self) -> io::Result<()> {
        let mut txn = self
            .active
            .take()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no active transaction"))?;
        if txn.state != TxnState::Open {
            self.active = Some(txn);
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "transaction is not open",
            ));
        }

        if let Err(error) = self.write_transaction_records(txn.id, &txn.operations, false) {
            // No in-memory mutation is published until the commit marker is
            // durable. Keep the transaction available for explicit rollback.
            self.active = Some(txn);
            return Err(error);
        }

        self.apply_transaction_operations(&txn.operations);
        txn.state = TxnState::Committed;
        self.maybe_flush()
    }

    /// Roll back the current transaction.
    pub fn rollback(&mut self) -> io::Result<()> {
        let mut txn = self
            .active
            .take()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no active transaction"))?;
        if let Err(error) = self.wal.append(&WalRecord::Abort { txn_id: txn.id }) {
            if !self.wal.is_poisoned() {
                self.wal.poison();
            }
            self.active = Some(txn);
            return Err(error);
        }
        txn.state = TxnState::Aborted;
        Ok(())
    }

    /// Force a memtable flush to a new sorted run.
    pub fn flush(&mut self) -> io::Result<()> {
        self.flush_memtables()
    }

    /// Checkpoint: flush + truncate WAL (after a successful flush).
    pub fn checkpoint(&mut self) -> io::Result<()> {
        if self.active.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot checkpoint with an active transaction",
            ));
        }
        self.flush_memtables()?;
        self.catalog.save(self.dir.join("catalog.bin"))?;
        // Tombstones are not yet encoded in SSTables. Keep the WAL as their
        // durable source until compaction can persist deletion markers.
        if self.tombstones.values().all(HashSet::is_empty) {
            self.wal.truncate()?;
        }
        Ok(())
    }

    fn exec_stmt(&mut self, stmt: Statement) -> io::Result<usize> {
        match stmt {
            Statement::CreateTable { name, columns } => {
                if self.active.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "DDL is not allowed inside an active transaction",
                    ));
                }
                if self.catalog.tables.contains_key(&name) {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("table '{}' already exists", name),
                    ));
                }
                let table = Table {
                    name: name.clone(),
                    columns,
                    indexes: Vec::new(),
                };
                self.wal.append(&WalRecord::CreateTable {
                    name: name.clone(),
                    schema: table.clone(),
                })?;
                self.catalog.tables.insert(name, table);
                self.catalog.save(self.dir.join("catalog.bin"))?;
                Ok(0)
            }
            Statement::CreateIndex {
                name,
                table,
                column,
            } => {
                if self.active.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "DDL is not allowed inside an active transaction",
                    ));
                }
                let schema = self.catalog.tables.get(&table).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotFound, format!("table '{}' not found", table))
                })?;
                if schema.indexes.iter().any(|index| index.name == name) {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("index '{}' already exists", name),
                    ));
                }
                if !schema.columns.iter().any(|item| item.name == column) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("unknown index column '{}'", column),
                    ));
                }
                self.wal.append(&WalRecord::CreateIndex {
                    name: name.clone(),
                    table: table.clone(),
                    column: column.clone(),
                })?;
                self.catalog.tables.get_mut(&table).expect("validated table").indexes.push(IndexDef {
                    name,
                    column,
                });
                self.catalog.save(self.dir.join("catalog.bin"))?;
                Ok(0)
            }
            Statement::Insert { table, values } => {
                let schema = self
                    .catalog
                    .tables
                    .get(&table)
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::NotFound, format!("table '{}' not found", table))
                    })?
                    .clone();
                if values.len() != schema.columns.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "column count mismatch",
                    ));
                }
                let pk_idx = schema
                    .columns
                    .iter()
                    .position(|c| c.primary_key)
                    .unwrap_or(0);
                validate_row(&schema, &values)?;
                let pk = values[pk_idx].to_string();
                if self.get_row(&table, &pk)?.is_some() {
                    return Err(io::Error::new(io::ErrorKind::AlreadyExists, "duplicate primary key"));
                }
                let row: Row = values;

                if let Some(ref mut txn) = self.active {
                    txn.operations.push(TxnOp::Put { table, pk, row });
                    return Ok(1);
                }

                self.wal.append(&WalRecord::Put {
                    table: table.clone(),
                    pk: pk.clone(),
                    row: row.clone(),
                })?;
                self.tombstones.entry(table.clone()).or_default().remove(&pk);
                self.memtables
                    .entry(table)
                    .or_default()
                    .insert(pk, row);
                self.maybe_flush()?;
                Ok(1)
            }
            Statement::Delete { table, where_clause } => {
                let keys = self.collect_keys(&table, &where_clause)?;
                let count = keys.len();
                let operations: Vec<TxnOp> = keys
                    .into_iter()
                    .map(|pk| TxnOp::Delete {
                        table: table.clone(),
                        pk,
                    })
                    .collect();
                if let Some(txn) = self.active.as_mut() {
                    txn.operations.extend(operations);
                } else {
                    self.commit_autocommit_operations(operations)?;
                }
                Ok(count)
            }
            Statement::Update {
                table,
                assignments,
                where_clause,
            } => {
                let keys = self.collect_keys(&table, &where_clause)?;
                let schema = self.catalog.tables.get(&table).cloned().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotFound, format!("table '{}' not found", table))
                })?;
                let mut operations = Vec::with_capacity(keys.len());
                for pk in keys {
                    let mut row = self
                        .get_row(&table, &pk)?
                        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "row vanished"))?;
                    for (col, val) in &assignments {
                        let idx = schema.columns.iter().position(|c| &c.name == col)
                            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, format!("unknown column '{}'", col)))?;
                        if schema.columns[idx].primary_key {
                            return Err(io::Error::new(io::ErrorKind::InvalidInput, "updating a primary key is not supported"));
                        }
                        validate_value(&schema.columns[idx].ty, val, false)?;
                        row[idx] = val.clone();
                    }
                    validate_row(&schema, &row)?;
                    operations.push(TxnOp::Put { table: table.clone(), pk, row });
                }
                let count = operations.len();
                if let Some(txn) = self.active.as_mut() {
                    txn.operations.extend(operations);
                } else {
                    self.commit_autocommit_operations(operations)?;
                }
                Ok(count)
            }
            Statement::Select { .. } => {
                let mut result = QueryResult::default();
                self.exec_select(stmt, &mut result)?;
                Ok(result.rows.len())
            }
            Statement::Begin => {
                self.begin()?;
                Ok(0)
            }
            Statement::Commit => {
                self.commit()?;
                Ok(0)
            }
            Statement::Rollback => {
                self.rollback()?;
                Ok(0)
            }
        }
    }

    fn exec_select(&self, stmt: Statement, out: &mut QueryResult) -> io::Result<()> {
        let Statement::Select {
            columns,
            table,
            where_clause,
            limit,
        } = stmt
        else {
            return Ok(());
        };

        if limit == Some(0) {
            return Ok(());
        }
        let schema = self.catalog.tables.get(&table).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("table '{}' not found", table))
        })?;
        let projection: Vec<usize> = if columns.len() == 1 && columns[0] == "*" {
            (0..schema.columns.len()).collect()
        } else {
            columns
                .iter()
                .map(|column| {
                    schema
                        .columns
                        .iter()
                        .position(|item| &item.name == column)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                format!("unknown column '{}'", column),
                            )
                        })
                })
                .collect::<io::Result<Vec<_>>>()?
        };

        let rows = self.visible_rows(&table)?;
        for row in rows.values() {
            if let Some(predicate) = &where_clause {
                if !eval_predicate(predicate, row, schema)? {
                    continue;
                }
            }
            out.rows.push(projection.iter().map(|index| row[*index].clone()).collect());
            if limit.is_some_and(|maximum| out.rows.len() >= maximum) {
                break;
            }
        }
        Ok(())
    }

    /// Materialize the latest visible value for each key. Runs are stored
    /// newest-first, so replay them oldest-first and then overlay the memtable,
    /// tombstones, and the active transaction's ordered operations.
    fn visible_rows(&self, table: &str) -> io::Result<BTreeMap<String, Row>> {
        let schema = self.catalog.tables.get(table).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("table '{}' not found", table))
        })?;
        let mut visible = BTreeMap::new();
        for run in self.runs.iter().rev() {
            for (key, row) in run.scan(table)? {
                visible.insert(key, row);
            }
        }
        if let Some(memtables) = self.memtables.get(table) {
            visible.extend(memtables.iter().map(|(key, row)| (key.clone(), row.clone())));
        }
        if let Some(deleted) = self.tombstones.get(table) {
            for key in deleted {
                visible.remove(key);
            }
        }
        if let Some(transaction) = &self.active {
            for operation in &transaction.operations {
                match operation {
                    TxnOp::Put { table: op_table, pk, row } if op_table == table => {
                        visible.insert(pk.clone(), row.clone());
                    }
                    TxnOp::Delete { table: op_table, pk } if op_table == table => {
                        visible.remove(pk);
                    }
                    _ => {}
                }
            }
        }
        for (key, row) in &visible {
            validate_row(schema, row).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "stored row violates table schema")
            })?;
            let pk_index = schema.columns.iter().position(|column| column.primary_key).unwrap_or(0);
            if row[pk_index].to_string() != *key {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "stored row primary key does not match its index key"));
            }
        }
        Ok(visible)
    }

    fn get_row(&self, table: &str, pk: &str) -> io::Result<Option<Row>> {
        Ok(self.visible_rows(table)?.remove(pk))
    }

    fn collect_keys(
        &self,
        table: &str,
        where_clause: &Option<sql::Predicate>,
    ) -> io::Result<Vec<String>> {
        let schema = self.catalog.tables.get(table).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("table '{}' not found", table))
        })?;
        let rows = self.visible_rows(table)?;
        let mut keys = Vec::new();
        for (key, row) in rows {
            if let Some(predicate) = where_clause {
                if !eval_predicate(predicate, &row, schema)? {
                    continue;
                }
            }
            keys.push(key);
        }
        Ok(keys)
    }

    fn maybe_flush(&mut self) -> io::Result<()> {
        let total: usize = self.memtables.values().map(|m| m.len()).sum();
        if total >= MEMTABLE_FLUSH_THRESHOLD {
            self.flush_memtables()?;
        }
        Ok(())
    }

    fn flush_memtables(&mut self) -> io::Result<()> {
        if self.memtables.values().all(|m| m.is_empty()) {
            return Ok(());
        }
        let mut run_id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| io::Error::other(error.to_string()))?
            .as_nanos();
        let path = loop {
            let candidate = self.dir.join(format!("run-{:020}.sst", run_id));
            if !candidate.exists() {
                break candidate;
            }
            run_id = run_id.checked_add(1)
                .ok_or_else(|| io::Error::other("SSTable run identifier space exhausted"))?;
        };
        let sst = SSTable::build(&path, &self.memtables)?;
        self.runs.insert(0, sst);
        self.memtables.clear();
        // Do not discard old runs without a compaction pass: dropping one
        // here would silently lose keys that only exist in that run.
        Ok(())
    }
}

fn validate_row(schema: &Table, row: &Row) -> io::Result<()> {
    if row.len() != schema.columns.len() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "column count mismatch"));
    }
    for (column, value) in schema.columns.iter().zip(row) {
        validate_value(&column.ty, value, column.primary_key)?;
    }
    Ok(())
}

fn validate_value(ty: &ColumnType, value: &Value, primary_key: bool) -> io::Result<()> {
    let valid = match value {
        Value::Null => !primary_key,
        Value::Integer(_) => *ty == ColumnType::Integer,
        Value::Text(_) => *ty == ColumnType::Text,
        Value::Real(_) => *ty == ColumnType::Real,
    };
    if valid { Ok(()) } else {
        Err(io::Error::new(io::ErrorKind::InvalidInput, "value does not match column type or primary-key constraint"))
    }
}

fn apply_wal_record(
    memtables: &mut BTreeMap<String, BTreeMap<String, Row>>,
    tombstones: &mut BTreeMap<String, HashSet<String>>,
    catalog: &mut Catalog,
    rec: &WalRecord,
) {
    match rec {
        WalRecord::Put { table, pk, row } => {
            tombstones.entry(table.clone()).or_default().remove(pk);
            memtables
                .entry(table.clone())
                .or_default()
                .insert(pk.clone(), row.clone());
        }
        WalRecord::Delete { table, pk } => {
            if let Some(mt) = memtables.get_mut(table) {
                mt.remove(pk);
            }
            tombstones.entry(table.clone()).or_default().insert(pk.clone());
        }
        WalRecord::CreateTable { name, schema } => {
            catalog.tables.insert(name.clone(), schema.clone());
        }
        WalRecord::CreateIndex { name, table, column } => {
            if let Some(t) = catalog.tables.get_mut(table) {
                // The catalog may already contain this DDL if the process
                // saved it before crashing but had not checkpointed the WAL.
                // Replay must therefore be idempotent.
                if !t.indexes.iter().any(|index| index.name == *name) {
                    t.indexes.push(IndexDef {
                        name: name.clone(),
                        column: column.clone(),
                    });
                }
            }
        }
        WalRecord::Begin { .. } | WalRecord::Commit { .. } | WalRecord::Abort { .. } => {}
    }
}

fn eval_predicate(
    pred: &sql::Predicate,
    row: &Row,
    schema: &Table,
) -> io::Result<bool> {
    match pred {
        sql::Predicate::Eq { column, value } => {
            let idx = schema
                .columns
                .iter()
                .position(|c| &c.name == column)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("unknown column '{}'", column),
                    )
                })?;
            Ok(&row[idx] == value)
        }
        sql::Predicate::Ne { column, value } => {
            let idx = schema
                .columns
                .iter()
                .position(|c| &c.name == column)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("unknown column '{}'", column),
                    )
                })?;
            Ok(&row[idx] != value)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn tmp_dir() -> PathBuf {
        let n = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let p = std::env::temp_dir().join(format!("cinder-test-{}", n));
        let _ = fs::remove_dir_all(&p);
        p
    }

    #[test]
    fn rejects_duplicate_primary_keys_and_type_mismatches() {
        let dir = tmp_dir();
        let mut db = Database::open(&dir).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'first')").unwrap();
        assert_eq!(db.execute("INSERT INTO t VALUES (1, 'second')").unwrap_err().kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(db.execute("INSERT INTO t VALUES ('wrong', 'value')").unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(db.query("SELECT name FROM t WHERE id = 1").unwrap()[0][0], Value::Text("first".into()));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_unknown_and_primary_key_updates() {
        let dir = tmp_dir();
        let mut db = Database::open(&dir).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'first')").unwrap();
        assert_eq!(db.execute("UPDATE t SET missing = 'x' WHERE id = 1").unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(db.execute("UPDATE t SET id = 2 WHERE id = 1").unwrap_err().kind(), io::ErrorKind::InvalidInput);
        let rows = db.query("SELECT id FROM t WHERE id = 1").unwrap();
        assert_eq!(rows[0][0], Value::Integer(1));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_sstable_fails_open_instead_of_silently_dropping_rows() {
        let dir = tmp_dir();
        {
            let mut db = Database::open(&dir).unwrap();
            db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)").unwrap();
            db.execute("INSERT INTO t VALUES (1, 'durable')").unwrap();
            db.flush().unwrap();
        }
        let run = fs::read_dir(&dir).unwrap()
            .filter_map(Result::ok)
            .find(|entry| entry.path().extension().is_some_and(|ext| ext == "sst"))
            .unwrap();
        let file = fs::OpenOptions::new().write(true).open(run.path()).unwrap();
        file.set_len(2).unwrap();
        assert_eq!(Database::open(&dir).err().unwrap().kind(), io::ErrorKind::InvalidData);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn create_insert_select() {
        let dir = tmp_dir();
        let mut db = Database::open(&dir).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        db.execute("INSERT INTO t VALUES (1, 'alice')").unwrap();
        db.execute("INSERT INTO t VALUES (2, 'bob')").unwrap();
        let rows = db.query("SELECT id, name FROM t WHERE id = 1").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][1], Value::Text("alice".into()));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn transaction_commit() {
        let dir = tmp_dir();
        let mut db = Database::open(&dir).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        db.begin().unwrap();
        db.execute("INSERT INTO t VALUES (10, 'x')").unwrap();
        db.commit().unwrap();
        let rows = db.query("SELECT id, v FROM t WHERE id = 10").unwrap();
        assert_eq!(rows.len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn transaction_rollback() {
        let dir = tmp_dir();
        let mut db = Database::open(&dir).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        db.begin().unwrap();
        db.execute("INSERT INTO t VALUES (20, 'y')").unwrap();
        db.rollback().unwrap();
        let rows = db.query("SELECT id FROM t WHERE id = 20").unwrap();
        assert!(rows.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn recovery_after_reopen() {
        let dir = tmp_dir();
        {
            let mut db = Database::open(&dir).unwrap();
            db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
                .unwrap();
            db.execute("INSERT INTO t VALUES (7, 'recovered')").unwrap();
        }
        let mut db = Database::open(&dir).unwrap();
        let rows = db.query("SELECT name FROM t WHERE id = 7").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Text("recovered".into()));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn create_index_replay_is_idempotent_when_catalog_was_saved() {
        let dir = tmp_dir();
        {
            let mut db = Database::open(&dir).unwrap();
            db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)").unwrap();
            db.checkpoint().unwrap();
            db.execute("CREATE INDEX idx_email ON users (email)").unwrap();
        }

        let db = Database::open(&dir).unwrap();
        let indexes = &db.catalog.tables["users"].indexes;
        assert_eq!(indexes.len(), 1);
        assert_eq!(indexes[0].name, "idx_email");
        assert_eq!(indexes[0].column, "email");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn secondary_index_declared() {
        let dir = tmp_dir();
        let mut db = Database::open(&dir).unwrap();
        db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_email ON users (email)")
            .unwrap();
        assert!(db.catalog.tables["users"]
            .indexes
            .iter()
            .any(|i| i.name == "idx_email"));
        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn uncommitted_transaction_is_discarded_after_reopen() {
        let dir = tmp_dir();
        {
            let mut db = Database::open(&dir).unwrap();
            db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
            db.begin().unwrap();
            db.execute("INSERT INTO t VALUES (1, 'not-durable')").unwrap();
        }

        let mut db = Database::open(&dir).unwrap();
        let rows = db.query("SELECT id FROM t WHERE id = 1").unwrap();
        assert!(rows.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn committed_transaction_recovers_after_reopen() {
        let dir = tmp_dir();
        {
            let mut db = Database::open(&dir).unwrap();
            db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
            db.begin().unwrap();
            db.execute("INSERT INTO t VALUES (2, 'committed')").unwrap();
            db.commit().unwrap();
        }

        let mut db = Database::open(&dir).unwrap();
        let rows = db.query("SELECT v FROM t WHERE id = 2").unwrap();
        assert_eq!(rows, vec![vec![Value::Text("committed".into())]]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn recovery_truncates_torn_tail_before_later_appends() {
        let dir = tmp_dir();
        {
            let mut db = Database::open(&dir).unwrap();
            db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
            db.execute("INSERT INTO t VALUES (1, 'before')").unwrap();
        }

        let wal_path = dir.join("cinder.wal");
        {
            use std::io::Write;
            let mut file = fs::OpenOptions::new().append(true).open(&wal_path).unwrap();
            file.write_all(&[0x20, 0x00, 0x00]).unwrap();
            file.sync_all().unwrap();
        }

        {
            let mut db = Database::open(&dir).unwrap();
            db.execute("INSERT INTO t VALUES (2, 'after')").unwrap();
        }

        let mut db = Database::open(&dir).unwrap();
        let rows = db.query("SELECT v FROM t WHERE id = 2").unwrap();
        assert_eq!(rows, vec![vec![Value::Text("after".into())]]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn transaction_ids_continue_after_reopen() {
        let dir = tmp_dir();
        let first_id = {
            let mut db = Database::open(&dir).unwrap();
            let id = db.begin().unwrap();
            db.rollback().unwrap();
            id.0
        };
        let mut db = Database::open(&dir).unwrap();
        let next_id = db.begin().unwrap().0;
        assert!(next_id > first_id);
        db.rollback().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_tombstone_hides_flushed_rows_after_reopen() {
        let dir = tmp_dir();
        {
            let mut db = Database::open(&dir).unwrap();
            db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
            db.execute("INSERT INTO t VALUES (1, 'old')").unwrap();
            db.flush().unwrap();
            assert_eq!(db.execute("DELETE FROM t WHERE id = 1").unwrap(), 1);
            db.checkpoint().unwrap();
        }

        let mut db = Database::open(&dir).unwrap();
        assert!(db.query("SELECT id FROM t WHERE id = 1").unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_autocommit_transaction_is_aborted_before_later_records() {
        let dir = tmp_dir();
        {
            let mut db = Database::open(&dir).unwrap();
            let oversized = Value::Text("x".repeat(17 * 1024 * 1024));
            let operations = vec![TxnOp::Put {
                table: "users".into(),
                pk: "1".into(),
                row: vec![Value::Integer(1), oversized],
            }];
            assert!(db.commit_autocommit_operations(operations).is_err());
            assert!(!db.wal.is_poisoned());

            db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
                .unwrap();
            db.execute("INSERT INTO users VALUES (1, 'after-abort')")
                .unwrap();
        }

        let mut reopened = Database::open(&dir).unwrap();
        let rows = reopened
            .query("SELECT name FROM users WHERE id = 1")
            .unwrap();
        assert_eq!(rows, vec![vec![Value::Text("after-abort".into())]]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn autocommit_multirow_update_and_delete_replay_as_complete_transactions() {
        let dir = tmp_dir();
        {
            let mut db = Database::open(&dir).unwrap();
            db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, score INTEGER)")
                .unwrap();
            db.execute("INSERT INTO users VALUES (1, 10)").unwrap();
            db.execute("INSERT INTO users VALUES (2, 20)").unwrap();

            assert_eq!(db.execute("UPDATE users SET score = 99").unwrap(), 2);
            let updated = db.query("SELECT score FROM users").unwrap();
            assert_eq!(
                updated,
                vec![vec![Value::Integer(99)], vec![Value::Integer(99)]]
            );

            assert_eq!(db.execute("DELETE FROM users WHERE score = 99").unwrap(), 2);
            assert!(db.query("SELECT id FROM users").unwrap().is_empty());

            let records = db.wal.recover().unwrap();
            let begins = records
                .iter()
                .filter(|record| matches!(record, WalRecord::Begin { .. }))
                .count();
            let commits = records
                .iter()
                .filter(|record| matches!(record, WalRecord::Commit { .. }))
                .count();
            assert_eq!(begins, 2);
            assert_eq!(commits, 2);
        }

        let mut reopened = Database::open(&dir).unwrap();
        assert!(reopened.query("SELECT id FROM users").unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn transaction_preserves_delete_then_insert_order() {
        let dir = tmp_dir();
        let mut db = Database::open(&dir).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'old')").unwrap();
        db.flush().unwrap();
        db.begin().unwrap();
        db.execute("DELETE FROM t WHERE id = 1").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'new')").unwrap();
        db.commit().unwrap();
        let rows = db.query("SELECT v FROM t WHERE id = 1").unwrap();
        assert_eq!(rows, vec![vec![Value::Text("new".into())]]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn transaction_preserves_insert_then_delete_order() {
        let dir = tmp_dir();
        let mut db = Database::open(&dir).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        db.begin().unwrap();
        db.execute("INSERT INTO t VALUES (1, 'temporary')").unwrap();
        db.execute("DELETE FROM t WHERE id = 1").unwrap();
        db.commit().unwrap();
        assert!(db.query("SELECT id FROM t WHERE id = 1").unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn transaction_reads_its_own_writes_and_updates() {
        let dir = tmp_dir();
        let mut db = Database::open(&dir).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        db.begin().unwrap();
        db.execute("INSERT INTO t VALUES (1, 'before')").unwrap();
        db.execute("UPDATE t SET v = 'after' WHERE id = 1").unwrap();
        let rows = db.query("SELECT v FROM t WHERE id = 1").unwrap();
        assert_eq!(rows, vec![vec![Value::Text("after".into())]]);
        db.commit().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

}
