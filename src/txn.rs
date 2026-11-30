//! Transaction operation buffering for WAL commit.

use crate::sql::Row;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnState {
    Open,
    Committed,
    Aborted,
}

#[derive(Debug, Clone)]
pub enum TxnOp {
    Put { table: String, pk: String, row: Row },
    Delete { table: String, pk: String },
}

pub struct Txn {
    pub id: u64,
    pub state: TxnState,
    /// Ordered operations preserve insert/delete/update ordering at commit.
    pub operations: Vec<TxnOp>,
}

impl Txn {
    pub fn new(id: u64) -> Self {
        Self {
            id,
            state: TxnState::Open,
            operations: Vec::new(),
        }
    }
}
