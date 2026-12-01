//! Cinder command-line SQL shell.

use cinder::Database;
use std::env;
use std::io::{self, Write};
use std::path::PathBuf;

fn main() {
    if let Err(error) = run() {
        eprintln!("cinder: {error}");
        std::process::exit(1);
    }
}

fn run() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let first = args.next();
    if first.as_deref().is_some_and(|arg| arg == "--help" || arg == "-h") {
        println!("Cinder — embedded SQL database\n\nUSAGE:\n    cinder [DATA_DIRECTORY]\n\nCOMMANDS:\n    .quit, .exit    Exit the shell");
        return Ok(());
    }
    if args.next().is_some() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "expected at most one data directory"));
    }
    let dir = first.map(PathBuf::from).unwrap_or_else(|| PathBuf::from("cinder_data"));
    let mut db = Database::open(&dir)?;
    println!("Cinder SQL shell — {}", dir.display());
    println!("Enter one supported SQL statement per line; use .quit to exit.");

    let stdin = io::stdin();
    let mut line = String::new();
    loop {
        print!("cinder> ");
        io::stdout().flush()?;
        line.clear();
        if stdin.read_line(&mut line)? == 0 {
            break;
        }
        let statement = line.trim();
        if statement.is_empty() {
            continue;
        }
        if matches!(statement, ".quit" | ".exit") {
            break;
        }

        let is_select = statement
            .trim_start()
            .get(..6)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SELECT"));
        if is_select {
            match db.query(statement) {
                Ok(rows) => {
                    for row in &rows {
                        let cells: Vec<String> = row.iter().map(ToString::to_string).collect();
                        println!("{}", cells.join(" | "));
                    }
                    println!("({} rows)", rows.len());
                }
                Err(error) => eprintln!("error: {error}"),
            }
        } else {
            match db.execute(statement) {
                Ok(affected) => println!("ok ({affected})"),
                Err(error) => eprintln!("error: {error}"),
            }
        }
    }
    println!("bye");
    Ok(())
}
