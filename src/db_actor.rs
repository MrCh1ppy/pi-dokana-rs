use anyhow::Result;
use rusqlite::Connection;
use serde_json::{json, Value};
use std::{path::PathBuf, sync::mpsc as std_mpsc};
use tokio::sync::{mpsc, oneshot};

use crate::store::{db_call, waiting_child};
use crate::viewer_stream::ViewerStream;

enum DbOp {
    Call(String, Value, oneshot::Sender<Result<Value, String>>),
}

#[derive(Clone)]
pub(crate) struct Db(mpsc::Sender<DbOp>, ViewerStream);

impl Db {
    pub(crate) fn start(path: PathBuf) -> Self {
        // One blocking SQLite actor; Tokio connections hand it serialized operations.
        let (tx, mut rx) = mpsc::channel(256);
        let (stdtx, stdrx) = std_mpsc::channel();
        let stream = ViewerStream::new();
        let writer_stream = stream.clone();
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || run(path, stdrx, writer_stream, runtime));
        tokio::spawn(async move {
            while let Some(op) = rx.recv().await {
                if stdtx.send(op).is_err() {
                    break;
                }
            }
        });
        Self(tx, stream)
    }

    pub(crate) async fn call(&self, method: &str, params: Value) -> Result<Value> {
        if method == "viewer_revoke" {
            self.1.revoke().await;
            return Ok(json!({"revoked":true}));
        }
        if method == "viewer_scope" {
            let values = params["anchors"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("anchors array required"))?;
            if values.len() > 4096
                || values
                    .iter()
                    .any(|v| v.as_str().is_none_or(|s| s.is_empty() || s.len() > 256))
            {
                anyhow::bail!("invalid viewer scope anchors");
            }
            let anchors = values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            return Ok(json!({"token":self.1.set_scope(anchors).await,"expires_in":600}));
        }
        if method == "viewer_valid" {
            return Ok(
                json!({"valid":self.1.valid(params["token"].as_str().unwrap_or_default()).await}),
            );
        }
        if matches!(method, "viewer_snapshot" | "observe") {
            let anchors = self.1.anchors().await;
            let status = self.raw("task_status", json!({"anchors":anchors})).await?;
            let mut tasks = status["tasks"].as_array().cloned().unwrap_or_default();
            for task in tasks.iter_mut().filter_map(Value::as_object_mut) {
                // These task_status summaries are not filtered by viewer anchors.
                task.remove("unawaited");
                task.remove("diagnostic");
            }
            return self
                .1
                .snapshot(
                    params["token"].as_str().unwrap_or_default(),
                    params["cursor"].as_u64().unwrap_or(0),
                    tasks,
                )
                .await
                .ok_or_else(|| anyhow::anyhow!("viewer scope expired or changed"));
        }
        if method == "viewer_wait" {
            let token = params["token"].as_str().unwrap_or_default().to_owned();
            let mut receiver = self.1.subscribe().await;
            let timeout_ms = params["timeout_ms"]
                .as_u64()
                .unwrap_or(25_000)
                .clamp(1, 30_000);
            let changed = self
                .1
                .wait(
                    &token,
                    params["cursor"].as_u64().unwrap_or(0),
                    std::time::Duration::from_millis(timeout_ms),
                    &mut receiver,
                )
                .await;
            return Ok(json!({"changed":changed}));
        }
        self.raw(method, params).await
    }

    async fn raw(&self, method: &str, params: Value) -> Result<Value> {
        let (send, recv) = oneshot::channel();
        self.0.send(DbOp::Call(method.into(), params, send)).await?;
        recv.await?.map_err(anyhow::Error::msg)
    }
}

fn run(
    path: PathBuf,
    rx: std_mpsc::Receiver<DbOp>,
    stream: ViewerStream,
    runtime: tokio::runtime::Handle,
) {
    let mut db = Connection::open(path).expect("open journal");
    db.pragma_update(None, "journal_mode", "WAL").expect("WAL");
    db.execute_batch("PRAGMA foreign_keys=ON; CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY, request_id TEXT UNIQUE NOT NULL, prompt TEXT NOT NULL, status TEXT NOT NULL, result TEXT NOT NULL DEFAULT 'null', anchor TEXT, generation INTEGER NOT NULL DEFAULT 0, wait_request_id TEXT, settled INTEGER NOT NULL DEFAULT 0, owner_worker_id TEXT, created_at INTEGER NOT NULL DEFAULT (unixepoch())); CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL, status TEXT NOT NULL, result TEXT NOT NULL, anchor TEXT, acked INTEGER NOT NULL DEFAULT 0, claimed_by TEXT);").expect("schema");
    let _ = db.execute("DROP TABLE IF EXISTS activity", []);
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
    if !columns.iter().any(|c| c == "created_at") {
        db.execute(
            "ALTER TABLE tasks ADD COLUMN created_at INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .expect("migrate task created_at");
        db.execute(
            "UPDATE tasks SET created_at=unixepoch() WHERE created_at=0",
            [],
        )
        .expect("backfill task created_at");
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
        if method == "viewer_activity" {
            let id = params["task_id"].as_str().unwrap_or_default();
            let anchor = branch_anchor(&db, id);
            let root = branch_root(&db, id);
            let kind = params["kind"].as_str().unwrap_or("activity");
            let payload = params["payload"].as_str().unwrap_or_default();
            if kind.starts_with("tool_") {
                runtime.block_on(stream.publish_tool_for_root(
                    anchor.as_deref(),
                    root.as_deref(),
                    id,
                    kind,
                    payload,
                    params["call_id"].as_str().unwrap_or_default(),
                    params["duration_ms"].as_u64(),
                    params["outcome"].as_str(),
                ));
            } else {
                runtime.block_on(stream.publish_for_root(
                    anchor.as_deref(),
                    root.as_deref(),
                    id,
                    kind,
                    payload,
                ));
            }
            let _ = reply.send(Ok(json!({"published":anchor.is_some()})));
            continue;
        }
        let effective_method = if method == "authorized_call" {
            params["method"].as_str().unwrap_or_default()
        } else {
            method.as_str()
        };
        let effective_params = if method == "authorized_call" {
            &params["params"]
        } else {
            &params
        };
        let task_id = match effective_method {
            "delegate" => None,
            "wait" | "settled" => effective_params["worker_id"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| effective_params["task_id"].as_str().map(str::to_owned)),
            _ => effective_params["task_id"].as_str().map(str::to_owned),
        };
        let before = task_id.as_deref().and_then(|id| task_row(&db, id));
        let resumed_parent = if effective_method == "settled" {
            task_id.as_deref().and_then(|id| {
                db.query_row(
                    "SELECT owner_worker_id FROM tasks WHERE id=?",
                    [id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .ok()
                .flatten()
                .and_then(|parent| task_row(&db, &parent).map(|before| (parent, before)))
            })
        } else {
            None
        };
        let result = db_call(&mut db, &method, &params).map_err(|error| error.to_string());
        if let Ok(value) = &result {
            let id = if effective_method == "delegate" {
                value["task_id"].as_str()
            } else {
                task_id.as_deref()
            };
            if let Some(id) = id {
                if let Some(after) = task_row(&db, id) {
                    let kind = match (before.as_ref(), after.1.as_str()) {
                        (None, _) => Some("delegated"),
                        (Some(old), status) if old.1 != status => Some(
                            if matches!(
                                status,
                                "completed"
                                    | "completed_with_unawaited"
                                    | "needs_review"
                                    | "cancelled"
                            ) {
                                "terminal"
                            } else {
                                status
                            },
                        ),
                        (Some(old), _) if old.2 != after.2 && after.2.is_some() => Some("waiting"),
                        _ => None,
                    };
                    if let Some(kind) = kind {
                        let anchor = branch_anchor(&db, id);
                        let root = branch_root(&db, id);
                        let payload = if kind == "delegated" {
                            after.3
                        } else if kind == "waiting" {
                            waiting_child(&db, id, after.2.as_deref())
                                .ok()
                                .flatten()
                                .unwrap_or_default()
                        } else {
                            after.1.clone()
                        };
                        runtime.block_on(stream.publish_for_root(
                            anchor.as_deref(),
                            root.as_deref(),
                            id,
                            kind,
                            &payload,
                        ));
                    }
                }
            }
        }
        if result.is_ok() {
            if let Some((parent, before_parent)) = resumed_parent {
                if let Some(after_parent) = task_row(&db, &parent) {
                    if before_parent.1 == "waiting" && after_parent.1 == "running" {
                        let anchor = branch_anchor(&db, &parent);
                        let root = branch_root(&db, &parent);
                        runtime.block_on(stream.publish_for_root(
                            anchor.as_deref(),
                            root.as_deref(),
                            &parent,
                            "resumed",
                            "running",
                        ));
                    }
                }
            }
        }
        let _ = reply.send(result);
    }
}

fn task_row(db: &Connection, id: &str) -> Option<(String, String, Option<String>, String)> {
    db.query_row(
        "SELECT id,status,wait_request_id,prompt FROM tasks WHERE id=?",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )
    .ok()
}

fn branch_anchor(db: &Connection, id: &str) -> Option<String> {
    let mut current = id.to_owned();
    for _ in 0..64 {
        let row: Option<(Option<String>, Option<String>)> = db
            .query_row(
                "SELECT anchor,owner_worker_id FROM tasks WHERE id=?",
                [&current],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .ok();
        let (anchor, owner) = row?;
        if anchor.is_some() {
            return anchor;
        }
        current = owner?;
    }
    None
}

fn branch_root(db: &Connection, id: &str) -> Option<String> {
    let mut current = id.to_owned();
    for _ in 0..64 {
        let row: Option<(Option<String>, Option<String>)> = db
            .query_row(
                "SELECT anchor,owner_worker_id FROM tasks WHERE id=?",
                [&current],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .ok();
        let (anchor, owner) = row?;
        if anchor.is_some() {
            return Some(current);
        }
        current = owner?;
    }
    None
}
