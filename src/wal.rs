//! Length-prefixed CRC32 write-ahead log.
//!
//! Every durable mutation is appended as a framed record and synced.
//! Recovery rejects complete corrupt frames and truncates an incomplete final frame.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::catalog::Table;
use crate::sql::{Row, Value};

const MAX_WAL_RECORD_BYTES: usize = 16 * 1024 * 1024;

fn invalid_wal(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
        }
    }
    !crc
}

#[derive(Debug, Clone)]
pub enum WalRecord {
    Begin { txn_id: u64 },
    Commit { txn_id: u64 },
    Abort { txn_id: u64 },
    Put {
        table: String,
        pk: String,
        row: Row,
    },
    Delete {
        table: String,
        pk: String,
    },
    CreateTable {
        name: String,
        schema: Table,
    },
    CreateIndex {
        name: String,
        table: String,
        column: String,
    },
}

impl WalRecord {
    fn tag(&self) -> u8 {
        match self {
            WalRecord::Begin { .. } => 1,
            WalRecord::Commit { .. } => 2,
            WalRecord::Abort { .. } => 3,
            WalRecord::Put { .. } => 4,
            WalRecord::Delete { .. } => 5,
            WalRecord::CreateTable { .. } => 6,
            WalRecord::CreateIndex { .. } => 7,
        }
    }
}

fn encode_str(s: &str, out: &mut Vec<u8>) {
    let b = s.as_bytes();
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

fn encode_value(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::Null => out.push(0),
        Value::Integer(i) => {
            out.push(1);
            out.extend_from_slice(&i.to_le_bytes());
        }
        Value::Text(s) => {
            out.push(2);
            encode_str(s, out);
        }
        Value::Real(f) => {
            out.push(3);
            out.extend_from_slice(&f.to_le_bytes());
        }
    }
}

fn encode_row(row: &Row, out: &mut Vec<u8>) {
    out.extend_from_slice(&(row.len() as u32).to_le_bytes());
    for v in row {
        encode_value(v, out);
    }
}

fn encode_record(rec: &WalRecord) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(rec.tag());
    match rec {
        WalRecord::Begin { txn_id }
        | WalRecord::Commit { txn_id }
        | WalRecord::Abort { txn_id } => {
            body.extend_from_slice(&txn_id.to_le_bytes());
        }
        WalRecord::Put { table, pk, row } => {
            encode_str(table, &mut body);
            encode_str(pk, &mut body);
            encode_row(row, &mut body);
        }
        WalRecord::Delete { table, pk } => {
            encode_str(table, &mut body);
            encode_str(pk, &mut body);
        }
        WalRecord::CreateTable { name, schema } => {
            encode_str(name, &mut body);
            body.extend_from_slice(&(schema.columns.len() as u32).to_le_bytes());
            for c in &schema.columns {
                encode_str(&c.name, &mut body);
                body.push(match c.ty {
                    crate::catalog::ColumnType::Integer => 1,
                    crate::catalog::ColumnType::Text => 2,
                    crate::catalog::ColumnType::Real => 3,
                });
                body.push(if c.primary_key { 1 } else { 0 });
            }
        }
        WalRecord::CreateIndex { name, table, column } => {
            encode_str(name, &mut body);
            encode_str(table, &mut body);
            encode_str(column, &mut body);
        }
    }
    let checksum = crc32(&body);
    let mut frame = Vec::with_capacity(4 + body.len() + 4);
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(&body);
    frame.extend_from_slice(&checksum.to_le_bytes());
    frame
}

fn read_u32(buf: &[u8], off: usize) -> Option<u32> {
    let end = off.checked_add(4)?;
    let bytes = buf.get(off..end)?;
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}

fn read_u64(buf: &[u8], off: usize) -> Option<u64> {
    let end = off.checked_add(8)?;
    let bytes = buf.get(off..end)?;
    Some(u64::from_le_bytes(bytes.try_into().ok()?))
}

fn read_str(buf: &[u8], off: &mut usize) -> Option<String> {
    let len = read_u32(buf, *off)? as usize;
    *off += 4;
    let end = off.checked_add(len)?;
    let s = String::from_utf8(buf.get(*off..end)?.to_vec()).ok()?;
    *off = end;
    Some(s)
}

fn read_value(buf: &[u8], off: &mut usize) -> Option<Value> {
    let tag = *buf.get(*off)?;
    *off += 1;
    match tag {
        0 => Some(Value::Null),
        1 => {
            let end = off.checked_add(8)?;
            let bytes = buf.get(*off..end)?;
            let i = i64::from_le_bytes(bytes.try_into().ok()?);
            *off = end;
            Some(Value::Integer(i))
        }
        2 => Some(Value::Text(read_str(buf, off)?)),
        3 => {
            let end = off.checked_add(8)?;
            let bytes = buf.get(*off..end)?;
            let f = f64::from_le_bytes(bytes.try_into().ok()?);
            *off = end;
            Some(Value::Real(f))
        }
        _ => None,
    }
}

fn read_row(buf: &[u8], off: &mut usize) -> Option<Row> {
    let n = read_u32(buf, *off)? as usize;
    *off += 4;
    if n > buf.len().saturating_sub(*off) {
        return None;
    }
    let mut row = Vec::with_capacity(n);
    for _ in 0..n {
        row.push(read_value(buf, off)?);
    }
    Some(row)
}

fn decode_body(body: &[u8]) -> Option<WalRecord> {
    if body.is_empty() {
        return None;
    }
    let tag = body[0];
    let mut off = 1usize;
    let record = match tag {
        1 => {
            let id = read_u64(body, off)?;
            off += 8;
            Some(WalRecord::Begin { txn_id: id })
        }
        2 => {
            let id = read_u64(body, off)?;
            off += 8;
            Some(WalRecord::Commit { txn_id: id })
        }
        3 => {
            let id = read_u64(body, off)?;
            off += 8;
            Some(WalRecord::Abort { txn_id: id })
        }
        4 => {
            let table = read_str(body, &mut off)?;
            let pk = read_str(body, &mut off)?;
            let row = read_row(body, &mut off)?;
            Some(WalRecord::Put { table, pk, row })
        }
        5 => {
            let table = read_str(body, &mut off)?;
            let pk = read_str(body, &mut off)?;
            Some(WalRecord::Delete { table, pk })
        }
        6 => {
            let name = read_str(body, &mut off)?;
            let n = read_u32(body, off)? as usize;
            off += 4;
            if n > body.len().saturating_sub(off) / 6 {
                return None;
            }
            let mut columns = Vec::with_capacity(n);
            for _ in 0..n {
                let cname = read_str(body, &mut off)?;
                let ty = match *body.get(off)? {
                    1 => crate::catalog::ColumnType::Integer,
                    2 => crate::catalog::ColumnType::Text,
                    3 => crate::catalog::ColumnType::Real,
                    _ => return None,
                };
                off += 1;
                let pk = match *body.get(off)? {
                    0 => false,
                    1 => true,
                    _ => return None,
                };
                off += 1;
                columns.push(crate::catalog::Column {
                    name: cname,
                    ty,
                    primary_key: pk,
                });
            }
            Some(WalRecord::CreateTable {
                name: name.clone(),
                schema: Table {
                    name,
                    columns,
                    indexes: Vec::new(),
                },
            })
        }
        7 => {
            let name = read_str(body, &mut off)?;
            let table = read_str(body, &mut off)?;
            let column = read_str(body, &mut off)?;
            Some(WalRecord::CreateIndex {
                name,
                table,
                column,
            })
        }
        _ => None,
    };
    if off == body.len() { record } else { None }
}

pub struct Wal {
    file: File,
    poisoned: bool,
}

impl Wal {
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        Ok(Self {
            file,
            poisoned: false,
        })
    }

    pub fn append(&mut self, rec: &WalRecord) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other("WAL handle is poisoned; recover before writing"));
        }
        let frame = encode_record(rec);
        let record_len = frame.len().saturating_sub(8);
        if record_len == 0 || record_len > MAX_WAL_RECORD_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "WAL record exceeds the configured size limit",
            ));
        }
        let start = self.file.seek(SeekFrom::End(0))?;
        if let Err(error) = self.file.write_all(&frame).and_then(|_| self.file.sync_data()) {
            // Roll back and durably sync the truncation before allowing reuse.
            // If rollback is uncertain, reject later writes until recover().
            let rollback = self
                .file
                .set_len(start)
                .and_then(|_| self.file.sync_data())
                .and_then(|_| self.file.seek(SeekFrom::Start(start)).map(|_| ()));
            if rollback.is_err() {
                self.poisoned = true;
            }
            return Err(error);
        }
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other("WAL handle is poisoned; recover before syncing"));
        }
        if let Err(error) = self.file.sync_data() {
            self.poisoned = true;
            return Err(error);
        }
        Ok(())
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub(crate) fn poison(&mut self) {
        self.poisoned = true;
    }

    pub fn recover(&mut self) -> io::Result<Vec<WalRecord>> {
        self.poisoned = true;
        self.file.seek(SeekFrom::Start(0))?;
        let mut buf = Vec::new();
        self.file.read_to_end(&mut buf)?;
        let mut out = Vec::new();
        let mut off = 0usize;
        while off < buf.len() {
            let remaining = buf.len() - off;
            // A short length prefix or an incomplete frame is a torn tail.
            if remaining < 4 {
                break;
            }
            let len = read_u32(&buf, off)
                .ok_or_else(|| invalid_wal("invalid WAL length prefix"))? as usize;
            if len == 0 || len > MAX_WAL_RECORD_BYTES {
                return Err(invalid_wal("WAL record length is outside supported bounds"));
            }
            let body_start = off
                .checked_add(4)
                .ok_or_else(|| invalid_wal("WAL offset overflow"))?;
            let body_end = body_start
                .checked_add(len)
                .ok_or_else(|| invalid_wal("WAL length overflow"))?;
            let frame_end = body_end
                .checked_add(4)
                .ok_or_else(|| invalid_wal("WAL frame overflow"))?;
            if frame_end > buf.len() {
                break;
            }
            let stored_crc = read_u32(&buf, body_end).ok_or_else(|| invalid_wal("missing WAL checksum"))?;
            let body = &buf[body_start..body_end];
            if crc32(body) != stored_crc {
                return Err(invalid_wal("WAL checksum mismatch"));
            }
            let record = decode_body(body).ok_or_else(|| invalid_wal("invalid WAL record payload"))?;
            out.push(record);
            off = frame_end;
        }

        // Only an incomplete final frame may be discarded. A complete frame
        // with an invalid checksum or payload is corruption and is preserved
        // on disk so recovery cannot silently lose committed records.
        if off < buf.len() {
            self.file.set_len(off as u64)?;
            self.file.sync_data()?;
        }
        self.file.seek(SeekFrom::End(0))?;
        self.poisoned = false;
        Ok(out)
    }

    pub fn truncate(&mut self) -> io::Result<()> {
        self.poisoned = true;
        self.file.set_len(0)?;
        self.file.sync_data()?;
        self.file.seek(SeekFrom::Start(0))?;
        self.poisoned = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transaction_markers_decode_with_exact_payload_consumption() {
        for record in [
            WalRecord::Begin { txn_id: 17 },
            WalRecord::Commit { txn_id: 17 },
            WalRecord::Abort { txn_id: 17 },
        ] {
            let frame = encode_record(&record);
            let len = read_u32(&frame, 0).unwrap() as usize;
            let decoded = decode_body(&frame[4..4 + len]).unwrap();
            match (record, decoded) {
                (WalRecord::Begin { txn_id: a }, WalRecord::Begin { txn_id: b })
                | (WalRecord::Commit { txn_id: a }, WalRecord::Commit { txn_id: b })
                | (WalRecord::Abort { txn_id: a }, WalRecord::Abort { txn_id: b }) => assert_eq!(a, b),
                _ => panic!("transaction marker changed during WAL roundtrip"),
            }
        }
    }

    #[test]
    fn decoder_rejects_non_boolean_primary_key_marker() {
        let mut body = vec![6];
        encode_str("accounts", &mut body);
        body.extend_from_slice(&1u32.to_le_bytes());
        encode_str("id", &mut body);
        body.push(1); // Integer column type
        body.push(2); // Only 0 and 1 are valid boolean encodings.
        assert!(decode_body(&body).is_none());
    }

    #[test]
    fn decoder_rejects_trailing_bytes_and_invalid_utf8() {
        let mut body = vec![1];
        body.extend_from_slice(&1u64.to_le_bytes());
        body.push(0xff);
        assert!(decode_body(&body).is_none());

        let mut invalid_string = vec![4];
        invalid_string.extend_from_slice(&1u32.to_le_bytes());
        invalid_string.push(0xff);
        invalid_string.extend_from_slice(&0u32.to_le_bytes());
        invalid_string.extend_from_slice(&0u32.to_le_bytes());
        assert!(decode_body(&invalid_string).is_none());
    }

    fn temp_wal_path(label: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "cinder-wal-{label}-{}-{nonce}.wal",
            std::process::id()
        ))
    }

    #[test]
    fn recovery_rejects_complete_corrupt_frames_without_truncating() {
        let path = temp_wal_path("corrupt");
        let mut wal = Wal::open(&path).unwrap();
        wal.append(&WalRecord::Begin { txn_id: 17 }).unwrap();
        drop(wal);

        let mut bytes = std::fs::read(&path).unwrap();
        bytes[4] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();
        let damaged_len = std::fs::metadata(&path).unwrap().len();

        let mut wal = Wal::open(&path).unwrap();
        let error = wal.recover().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(wal.is_poisoned());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), damaged_len);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn recovery_truncates_only_an_incomplete_final_frame() {
        let path = temp_wal_path("torn");
        let mut wal = Wal::open(&path).unwrap();
        wal.append(&WalRecord::Begin { txn_id: 18 }).unwrap();
        drop(wal);
        let good_len = std::fs::metadata(&path).unwrap().len();

        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(&[1, 2]).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let mut wal = Wal::open(&path).unwrap();
        assert_eq!(wal.recover().unwrap().len(), 1);
        assert!(!wal.is_poisoned());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), good_len);
        let _ = std::fs::remove_file(&path);
    }
}
