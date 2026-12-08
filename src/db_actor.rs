use anyhow::Result;
use rusqlite::Connection;
use serde_json::Value;
use std::{path::PathBuf, sync::mpsc as std_mpsc};
use tokio::sync::{mpsc, oneshot};

use crate::store::db_call;

enum DbOp {
    Call(String, Value, oneshot::Sender<Result<Value, String>>),
}

#[derive(Clone)]
pub(crate) struct Db(mpsc::Sender<DbOp>);

impl Db {
    pub(crate) fn start(path: PathBuf) -> Self {
        // One blocking SQLite actor; Tokio connections hand it serialized operations.
        let (tx, mut rx) = mpsc::channel(256);
        let (stdtx, stdrx) = std_mpsc::channel();
        std::thread::spawn(move || run(path, stdrx));
        tokio::spawn(async move {
            while let Some(op) = rx.recv().await {
                if stdtx.send(op).is_err() {
                    break;
                }
            }
        });
        Self(tx)
    }

    pub(crate) async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let (send, recv) = oneshot::channel();
        self.0.send(DbOp::Call(method.into(), params, send)).await?;
        recv.await?.map_err(anyhow::Error::msg)
    }
}

fn run(path: PathBuf, rx: std_mpsc::Receiver<DbOp>) {
    let mut db = Connection::open(path).expect("open journal");
    db.pragma_update(None, "journal_mode", "WAL").expect("WAL");
    init_schema(&mut db).expect("schema");
    while let Ok(DbOp::Call(method, params, reply)) = rx.recv() {
        let result = db_call(&mut db, &method, &params).map_err(|error| error.to_string());
        let _ = reply.send(result);
    }
}

pub(crate) fn init_schema(db: &mut Connection) -> rusqlite::Result<()> {
    db.pragma_update(None, "foreign_keys", "ON")?;
    let tx = db.transaction()?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY, request_id TEXT UNIQUE NOT NULL, prompt TEXT NOT NULL, status TEXT NOT NULL, result TEXT NOT NULL DEFAULT 'null', anchor TEXT, generation INTEGER NOT NULL DEFAULT 0, wait_request_id TEXT, settled INTEGER NOT NULL DEFAULT 0, owner_worker_id TEXT, role TEXT); CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL, status TEXT NOT NULL, result TEXT NOT NULL, anchor TEXT, acked INTEGER NOT NULL DEFAULT 0, claimed_by TEXT);")?;
    let task_columns = columns(&tx, "PRAGMA table_info(tasks)")?;
    for (column, definition) in [
        ("wait_request_id", "TEXT"),
        ("settled", "INTEGER NOT NULL DEFAULT 0"),
        ("owner_worker_id", "TEXT"),
        ("role", "TEXT"),
    ] {
        if !task_columns.iter().any(|c| c == column) {
            tx.execute(
                &format!("ALTER TABLE tasks ADD COLUMN {column} {definition}"),
                [],
            )?;
        }
    }
    if !task_columns.iter().any(|c| c == "role") {
        // Old frontend roots map to Alfred. A child's specialist role cannot be inferred.
        tx.execute(
            "UPDATE tasks SET role='alfred' WHERE owner_worker_id IS NULL",
            [],
        )?;
    }
    let event_columns = columns(&tx, "PRAGMA table_info(events)")?;
    if !event_columns.iter().any(|c| c == "claimed_by") {
        tx.execute("ALTER TABLE events ADD COLUMN claimed_by TEXT", [])?;
    }
    tx.commit()
}

fn columns(db: &Connection, pragma: &str) -> rusqlite::Result<Vec<String>> {
    let mut stmt = db.prepare(pragma)?;
    let rows = stmt.query_map([], |r| r.get(1))?;
    rows.collect()
}
