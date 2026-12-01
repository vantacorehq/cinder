//! Table schemas, columns and secondary index definitions.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;

#[derive(Debug, Clone, PartialEq)]
pub enum ColumnType {
    Integer,
    Text,
    Real,
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
    pub primary_key: bool,
}

#[derive(Debug, Clone)]
pub struct IndexDef {
    pub name: String,
    pub column: String,
}

#[derive(Debug, Clone)]
pub struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    pub indexes: Vec<IndexDef>,
}

#[derive(Debug, Clone, Default)]
pub struct Schema {
    pub tables: BTreeMap<String, Table>,
}

pub type Catalog = Schema;

impl Catalog {
    pub fn new() -> Self {
        Self {
            tables: BTreeMap::new(),
        }
    }

    pub fn save<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(self.tables.len() as u32).to_le_bytes());
        for (name, table) in &self.tables {
            write_str(&mut buf, name);
            buf.extend_from_slice(&(table.columns.len() as u32).to_le_bytes());
            for c in &table.columns {
                write_str(&mut buf, &c.name);
                buf.push(match c.ty {
                    ColumnType::Integer => 1,
                    ColumnType::Text => 2,
                    ColumnType::Real => 3,
                });
                buf.push(if c.primary_key { 1 } else { 0 });
            }
            buf.extend_from_slice(&(table.indexes.len() as u32).to_le_bytes());
            for idx in &table.indexes {
                write_str(&mut buf, &idx.name);
                write_str(&mut buf, &idx.column);
            }
        }
        let target = path.as_ref();
        let temporary = target.with_extension("catalog-tmp");
        let mut file = File::create(&temporary)?;
        file.write_all(&buf)?;
        file.sync_all()?;
        fs::rename(&temporary, target)?;
        let parent = target
            .parent()
            .filter(|directory| !directory.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(parent)?.sync_all()?;
        Ok(())
    }

    pub fn load<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let mut f = File::open(path)?;
        let mut buf = Vec::new();
        f.read_to_end(&mut buf)?;
        let mut off = 0usize;
        let n = read_u32(&buf, &mut off)? as usize;
        let mut tables = BTreeMap::new();
        for _ in 0..n {
            let name = read_str(&buf, &mut off)?;
            let ncols = read_u32(&buf, &mut off)? as usize;
            if ncols > buf.len().saturating_sub(off) / 6 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid catalog column count"));
            }
            let mut columns = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                let cname = read_str(&buf, &mut off)?;
                let ty = match *buf.get(off).ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "catalog column type"))? {
                    1 => ColumnType::Integer,
                    2 => ColumnType::Text,
                    3 => ColumnType::Real,
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "bad column type",
                        ))
                    }
                };
                off += 1;
                let pk = match *buf.get(off).ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "catalog primary-key flag"))? {
                    0 => false,
                    1 => true,
                    _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid catalog primary-key flag")),
                };
                off += 1;
                columns.push(Column {
                    name: cname,
                    ty,
                    primary_key: pk,
                });
            }
            let nidx = read_u32(&buf, &mut off)? as usize;
            if nidx > buf.len().saturating_sub(off) / 8 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid catalog index count"));
            }
            let mut indexes = Vec::with_capacity(nidx);
            for _ in 0..nidx {
                let iname = read_str(&buf, &mut off)?;
                let col = read_str(&buf, &mut off)?;
                indexes.push(IndexDef {
                    name: iname,
                    column: col,
                });
            }
            tables.insert(
                name.clone(),
                Table {
                    name,
                    columns,
                    indexes,
                },
            );
        }
        if off != buf.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "trailing bytes in catalog"));
        }
        Ok(Self { tables })
    }
}

fn write_str(buf: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
    buf.extend_from_slice(b);
}

fn read_u32(buf: &[u8], off: &mut usize) -> io::Result<u32> {
    let end = off.checked_add(4).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "catalog offset overflow"))?;
    let bytes = buf.get(*off..end).ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "catalog"))?;
    let v = u32::from_le_bytes(bytes.try_into().map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid catalog integer"))?);
    *off = end;
    Ok(v)
}

fn read_str(buf: &[u8], off: &mut usize) -> io::Result<String> {
    let len = read_u32(buf, off)? as usize;
    let end = off.checked_add(len).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "catalog string length overflow"))?;
    let bytes = buf.get(*off..end).ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "catalog str"))?;
    let s = String::from_utf8(bytes.to_vec()).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid UTF-8 in catalog"))?;
    *off = end;
    Ok(s)
}
