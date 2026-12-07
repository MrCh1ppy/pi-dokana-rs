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
    db.execute_batch("PRAGMA foreign_keys=ON; CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY, request_id TEXT UNIQUE NOT NULL, prompt TEXT NOT NULL, status TEXT NOT NULL, result TEXT NOT NULL DEFAULT 'null', anchor TEXT, generation INTEGER NOT NULL DEFAULT 0, wait_request_id TEXT, settled INTEGER NOT NULL DEFAULT 0, owner_worker_id TEXT); CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL, status TEXT NOT NULL, result TEXT NOT NULL, anchor TEXT, acked INTEGER NOT NULL DEFAULT 0, claimed_by TEXT);").expect("schema");
    let columns: Vec<String> = {
        let mut q = db
            .prepare("PRAGMA table_info(tasks)")
            .expect("task columns");
        q.query_map([], |r| r.get(1))
            .expect("task column rows")
            .map(Result::unwrap)
            .collect()
    };
    if !columns.iter().any(|c| c == "wait_request_id") {
        db.execute("ALTER TABLE tasks ADD COLUMN wait_request_id TEXT", [])
            .expect("migrate wait_request_id");
    }
    if !columns.iter().any(|c| c == "settled") {
        db.execute(
            "ALTER TABLE tasks ADD COLUMN settled INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .expect("migrate settled");
    }
    if !columns.iter().any(|c| c == "owner_worker_id") {
        db.execute("ALTER TABLE tasks ADD COLUMN owner_worker_id TEXT", [])
            .expect("migrate owner_worker_id");
    }
    let event_columns: Vec<String> = {
        let mut q = db
            .prepare("PRAGMA table_info(events)")
            .expect("event columns");
        q.query_map([], |r| r.get(1))
            .expect("event column rows")
            .map(Result::unwrap)
            .collect()
    };
    if !event_columns.iter().any(|c| c == "claimed_by") {
        db.execute("ALTER TABLE events ADD COLUMN claimed_by TEXT", [])
            .expect("migrate event claim");
    }
    while let Ok(DbOp::Call(method, params, reply)) = rx.recv() {
        let result = db_call(&mut db, &method, &params).map_err(|error| error.to_string());
        let _ = reply.send(result);
    }
}
