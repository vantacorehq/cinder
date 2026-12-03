//! Immutable sorted runs (SSTables).
//!
//! Simple binary format: sequence of (table, pk, row) records sorted by
//! (table, pk). Used after memtable flush.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_FILE_ID: AtomicU64 = AtomicU64::new(0);

use crate::sql::{Row, Value};

pub struct SSTable {
    path: PathBuf,
    /// In-memory index for the current process: table → (pk → byte range).
    /// Rebuilt on open. Fine for demo-scale data.
    index: BTreeMap<String, BTreeMap<String, (u64, u64)>>,
}

impl SSTable {
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = File::open(&path)?;
        let mut index: BTreeMap<String, BTreeMap<String, (u64, u64)>> = BTreeMap::new();
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;
        let mut off = 0usize;
        let mut previous_key: Option<(String, String)> = None;
        while off < buf.len() {
            let start = off as u64;
            let table = read_str(&buf, &mut off).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "truncated SSTable table name")
            })?;
            let pk = read_str(&buf, &mut off).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "truncated SSTable primary key")
            })?;
            read_row(&buf, &mut off).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "truncated or invalid SSTable row")
            })?;
            let current_key = (table.clone(), pk.clone());
            if previous_key.as_ref().is_some_and(|previous| previous >= &current_key) {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "SSTable keys are not strictly sorted"));
            }
            previous_key = Some(current_key);
            index
                .entry(table)
                .or_default()
                .insert(pk, (start, off as u64));
        }
        Ok(Self { path, index })
    }

    pub fn build<P: AsRef<Path>>(
        path: P,
        memtables: &BTreeMap<String, BTreeMap<String, Row>>,
    ) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if fs::symlink_metadata(&path).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "SSTable destination already exists",
            ));
        }
        let parent = path
            .parent()
            .filter(|directory| !directory.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let file_name = path
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "SSTable path has no file name"))?
            .to_string_lossy();
        let (temporary_path, mut file) = create_temporary_file(parent, &file_name)?;

        let build_result = (|| -> io::Result<BTreeMap<String, BTreeMap<String, (u64, u64)>>> {
            let mut index: BTreeMap<String, BTreeMap<String, (u64, u64)>> = BTreeMap::new();
            for (table, rows) in memtables {
                for (pk, row) in rows {
                    let offset = file.stream_position()?;
                    write_str(&mut file, table)?;
                    write_str(&mut file, pk)?;
                    write_row(&mut file, row)?;
                    let end = file.stream_position()?;
                    index
                        .entry(table.clone())
                        .or_default()
                        .insert(pk.clone(), (offset, end));
                }
            }
            file.sync_all()?;
            Ok(index)
        })();

        let index = match build_result {
            Ok(index) => index,
            Err(error) => {
                drop(file);
                let _ = fs::remove_file(&temporary_path);
                return Err(error);
            }
        };
        drop(file);

        if let Err(error) = fs::rename(&temporary_path, &path) {
            let _ = fs::remove_file(&temporary_path);
            return Err(error);
        }
        File::open(parent)?.sync_all()?;
        Ok(Self { path, index })
    }

    pub fn get(&self, table: &str, pk: &str) -> io::Result<Option<Row>> {
        let (offset, end) = match self.index.get(table).and_then(|m| m.get(pk)) {
            Some(&(start, end)) => (start, end),
            None => return Ok(None),
        };
        let length = usize::try_from(end - offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "SSTable record too large"))?;
        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0; length];
        file.read_exact(&mut buf)?;
        let mut off = 0usize;
        read_str(&buf, &mut off).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid SSTable table field"))?;
        read_str(&buf, &mut off).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid SSTable key field"))?;
        let row = read_row(&buf, &mut off).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid SSTable row"))?;
        if off != buf.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "trailing bytes in SSTable record"));
        }
        Ok(Some(row))
    }

    pub fn scan(&self, table: &str) -> io::Result<Vec<(String, Row)>> {
        let mut out = Vec::new();
        if let Some(map) = self.index.get(table) {
            for pk in map.keys() {
                if let Some(row) = self.get(table, pk)? {
                    out.push((pk.clone(), row));
                }
            }
        }
        Ok(out)
    }
}

fn create_temporary_file(parent: &Path, file_name: &str) -> io::Result<(PathBuf, File)> {
    for _ in 0..128 {
        let id = TEMP_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let temporary_path = parent.join(format!(
            ".{file_name}.{}.{}.tmp",
            std::process::id(),
            id
        ));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary_path)
        {
            Ok(file) => return Ok((temporary_path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not reserve a unique SSTable temporary file",
    ))
}

fn write_str<W: Write>(w: &mut W, s: &str) -> io::Result<()> {
    let b = s.as_bytes();
    w.write_all(&(b.len() as u32).to_le_bytes())?;
    w.write_all(b)?;
    Ok(())
}

fn write_value<W: Write>(w: &mut W, v: &Value) -> io::Result<()> {
    match v {
        Value::Null => w.write_all(&[0])?,
        Value::Integer(i) => {
            w.write_all(&[1])?;
            w.write_all(&i.to_le_bytes())?;
        }
        Value::Text(s) => {
            w.write_all(&[2])?;
            write_str(w, s)?;
        }
        Value::Real(f) => {
            w.write_all(&[3])?;
            w.write_all(&f.to_le_bytes())?;
        }
    }
    Ok(())
}

fn write_row<W: Write>(w: &mut W, row: &Row) -> io::Result<()> {
    w.write_all(&(row.len() as u32).to_le_bytes())?;
    for v in row {
        write_value(w, v)?;
    }
    Ok(())
}

fn read_u32(buf: &[u8], off: &mut usize) -> Option<u32> {
    let end = off.checked_add(4)?;
    let bytes = buf.get(*off..end)?;
    *off = end;
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}

fn read_str(buf: &[u8], off: &mut usize) -> Option<String> {
    let len = read_u32(buf, off)? as usize;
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
    let n = read_u32(buf, off)? as usize;
    if n > buf.len().saturating_sub(*off) {
        return None;
    }
    let mut row = Vec::with_capacity(n);
    for _ in 0..n {
        row.push(read_value(buf, off)?);
    }
    Some(row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("cinder-sstable-{}-{nonce}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn sample_memtables() -> BTreeMap<String, BTreeMap<String, Row>> {
        let mut rows = BTreeMap::new();
        rows.insert(
            "key-1".to_string(),
            vec![Value::Integer(7), Value::Text("durable".to_string())],
        );
        BTreeMap::from([("items".to_string(), rows)])
    }

    #[test]
    fn build_publishes_a_complete_sstable_and_removes_temporary_file() {
        let dir = temp_dir();
        let path = dir.join("run-0001.sst");
        let table = SSTable::build(&path, &sample_memtables()).unwrap();
        assert_eq!(
            table.get("items", "key-1").unwrap(),
            Some(vec![Value::Integer(7), Value::Text("durable".to_string())])
        );
        let files: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(files, vec![std::ffi::OsString::from("run-0001.sst")]);
        drop(table);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn build_does_not_overwrite_an_existing_sstable() {
        let dir = temp_dir();
        let path = dir.join("run-0001.sst");
        fs::write(&path, b"existing").unwrap();
        let error = SSTable::build(&path, &sample_memtables()).err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&path).unwrap(), b"existing");
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        fs::remove_dir_all(dir).unwrap();
    }
}
