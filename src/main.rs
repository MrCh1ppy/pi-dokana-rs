use anyhow::{anyhow, Context, Result};
use hmac::{Hmac, Mac};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    env,
    path::{Path, PathBuf},
    process::Stdio,
    sync::mpsc as std_mpsc,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    process::Command,
    sync::{mpsc, oneshot, Mutex},
};

#[derive(Serialize, Deserialize)]
struct Request {
    jsonrpc: String,
    id: Value,
    method: String,
    #[serde(default)]
    params: Value,
}
enum DbOp {
    Call(String, Value, oneshot::Sender<Result<Value, String>>),
}
enum WorkerCommand {
    Prompt(String),
    Finish,
    Cancel,
}
type Workers =
    std::sync::Arc<Mutex<std::collections::HashMap<String, mpsc::UnboundedSender<WorkerCommand>>>>;

fn worker_token(secret: &str, worker_id: &str, generation: i64) -> Result<String> {
    let key = hex::decode(secret).context("invalid daemon token")?;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(&key).map_err(|_| anyhow!("invalid worker token key"))?;
    let generation = generation.to_be_bytes();
    for part in [worker_id.as_bytes(), generation.as_slice()] {
        mac.update(&(part.len() as u64).to_be_bytes());
        mac.update(part);
    }
    Ok(hex::encode(mac.finalize().into_bytes()))
}

fn safe_error(value: &str) -> String {
    let mut safe = value.chars().take(512).collect::<String>();
    for marker in [
        "api_key",
        "api-key",
        "apikey",
        "access_token",
        "refresh_token",
        "authorization",
        "token",
    ] {
        let mut offset = 0;
        loop {
            let lower = safe.to_ascii_lowercase();
            let Some(found) = lower[offset..].find(marker) else {
                break;
            };
            let start = offset + found;
            let mut value_start = start + marker.len();
            while value_start < safe.len()
                && matches!(safe.as_bytes()[value_start], b' ' | b'\t' | b'\"' | b'\'')
            {
                value_start += 1;
            }
            if value_start >= safe.len() || !matches!(safe.as_bytes()[value_start], b'=' | b':') {
                offset = start + marker.len();
                continue;
            }
            value_start += 1;
            while value_start < safe.len()
                && matches!(safe.as_bytes()[value_start], b' ' | b'\t' | b'\"' | b'\'')
            {
                value_start += 1;
            }
            let end = safe[value_start..]
                .find([',', ';', '}', '\"', '\'', '\n'])
                .map(|n| value_start + n)
                .unwrap_or(safe.len());
            safe.replace_range(value_start..end, "[redacted]");
            offset = value_start + "[redacted]".len();
        }
    }
    let mut offset = 0;
    loop {
        let lower = safe.to_ascii_lowercase();
        let Some(found) = lower[offset..].find("bearer ") else {
            break;
        };
        let start = offset + found + "bearer ".len();
        let end = safe[start..]
            .find([' ', '\t', ',', ';', '\n', '\"', '\''])
            .map(|n| start + n)
            .unwrap_or(safe.len());
        safe.replace_range(start..end, "[redacted]");
        offset = start + "[redacted]".len();
    }
    safe
}

fn pi_result(
    message: Option<&Value>,
    aborted: bool,
    task_id: &str,
    generation: i64,
    pid: Option<u32>,
    stderr: &[String],
) -> (String, Value) {
    let stop_reason = message
        .and_then(|m| m["stopReason"].as_str())
        .unwrap_or("missing");
    let parts = message
        .and_then(|m| m["content"].as_array())
        .cloned()
        .unwrap_or_default();
    let text = parts
        .iter()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect::<Vec<_>>()
        .join("");
    let error = message
        .and_then(|m| m["errorMessage"].as_str())
        .map(safe_error);
    if !aborted && stop_reason == "stop" && !text.trim().is_empty() {
        return ("completed".into(), json!(text));
    }
    let reason = if aborted {
        "Pi agent run was aborted"
    } else if stop_reason == "error" {
        "Pi reported a provider/model error"
    } else if stop_reason == "missing" {
        "Pi settled without a final assistant message"
    } else if text.trim().is_empty() {
        "Pi settled without final assistant text"
    } else {
        "Pi settled with a non-final assistant stop reason"
    };
    let content_types = parts
        .iter()
        .filter_map(|part| part["type"].as_str())
        .collect::<Vec<_>>();
    let stderr = stderr
        .iter()
        .map(|line| safe_error(line))
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    let provider = message.and_then(|m| m["provider"].as_str()).map(safe_error);
    let model = message.and_then(|m| m["model"].as_str()).map(safe_error);
    (
        "needs_review".into(),
        json!({
            "reason":reason,"error":error,"stop_reason":stop_reason,"aborted":aborted,
            "content_types":content_types,"provider":provider,"model":model,
            "task_id":task_id,"generation":generation,"worker_pid":pid,
            "stderr":stderr,
        }),
    )
}

fn scope(cwd: &Path, session: &str) -> Result<String> {
    let canonical = cwd
        .canonicalize()
        .with_context(|| format!("canonicalize {}", cwd.display()))?;
    let mut h = Sha256::new();
    for part in [canonical.to_string_lossy().as_bytes(), session.as_bytes()] {
        h.update((part.len() as u64).to_be_bytes());
        h.update(part);
    }
    Ok(hex::encode(h.finalize()))
}
fn db_actor(path: PathBuf, rx: std_mpsc::Receiver<DbOp>) {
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
    while let Ok(DbOp::Call(method, p, reply)) = rx.recv() {
        let r = db_call(&mut db, &method, &p).map_err(|e| e.to_string());
        let _ = reply.send(r);
    }
}
fn db_call(db: &mut Connection, m: &str, p: &Value) -> Result<Value> {
    match m {
        "delegate" => {
            let req = p["request_id"]
                .as_str()
                .ok_or_else(|| anyhow!("request_id required"))?;
            let prompt = p["prompt"]
                .as_str()
                .ok_or_else(|| anyhow!("prompt required"))?;
            let owner = p["worker_id"].as_str();
            let existing: Option<(String, Option<String>)> = db
                .query_row(
                    "SELECT id,owner_worker_id FROM tasks WHERE request_id=?",
                    [req],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .ok();
            if let Some((id, existing_owner)) = existing {
                if existing_owner.as_deref() != owner {
                    return Err(anyhow!("request_id belongs to another worker"));
                }
                return Ok(json!({"task_id":id}));
            }
            let id = hex::encode(Sha256::digest(req.as_bytes()));
            db.execute(
                "INSERT INTO tasks(id,request_id,prompt,status,anchor,owner_worker_id) VALUES(?,?,?,'queued',?,?)",
                params![id, req, prompt, p["anchor"].as_str(),owner],
            )?;
            Ok(json!({"task_id":id}))
        }
        "authorize" => {
            let role = p["role"].as_str().ok_or_else(|| anyhow!("role required"))?;
            let method = p["method"]
                .as_str()
                .ok_or_else(|| anyhow!("method required"))?;
            if role == "frontend" {
                return Ok(
                    json!({"valid":matches!(method,"delegate"|"task_status"|"cancel"|"poll"|"ack")}),
                );
            }
            if role != "worker" {
                return Ok(json!({"valid":false}));
            }
            let id = p["worker_id"]
                .as_str()
                .ok_or_else(|| anyhow!("worker_id required"))?;
            let generation = p["generation"]
                .as_i64()
                .ok_or_else(|| anyhow!("generation required"))?;
            let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND generation=? AND status IN ('running','waiting'))",params![id,generation],|r|r.get(0))?;
            let valid = if !active {
                false
            } else {
                match method {
                    "delegate" | "settled" => true,
                    "wait" => {
                        if let Some(req) = p["request_id"].as_str() {
                            db.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE request_id=? AND owner_worker_id=?)",params![req,id],|r|r.get(0))?
                        } else if let Some(task) = p["task_id"].as_str() {
                            db.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND owner_worker_id=?)",params![task,id],|r|r.get(0))?
                        } else {
                            true
                        }
                    }
                    "task_status" | "cancel" => db.query_row(
                        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND owner_worker_id=?)",
                        params![p["task_id"].as_str().unwrap_or_default(), id],
                        |r| r.get(0),
                    )?,
                    "ack" => db.query_row(
                        "SELECT EXISTS(SELECT 1 FROM events WHERE id=? AND claimed_by=?)",
                        params![p["event_id"].as_i64().unwrap_or(-1), id],
                        |r| r.get(0),
                    )?,
                    _ => false,
                }
            };
            Ok(json!({"valid":valid}))
        }
        "authorized_call" => {
            let method = p["method"]
                .as_str()
                .ok_or_else(|| anyhow!("method required"))?;
            let params = &p["params"];
            let mut auth = params.clone();
            auth["role"] = p["role"].clone();
            auth["method"] = json!(method);
            for key in ["worker_id", "generation"] {
                if let Some(value) = p.get(key) {
                    auth[key] = value.clone();
                }
            }
            if db_call(db, "authorize", &auth)?["valid"] != true {
                return Err(anyhow!(
                    "method not authorized for this connection role or generation"
                ));
            }
            db_call(db, method, params)
        }
        "start_task" => {
            let id = p["task_id"]
                .as_str()
                .ok_or_else(|| anyhow!("task_id required"))?;
            let tx = db.transaction()?;
            let row: Option<(String, String)> = tx
                .query_row("SELECT prompt,status FROM tasks WHERE id=?", [id], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .ok();
            let Some((prompt, status)) = row else {
                return Err(anyhow!("task not found"));
            };
            if status != "queued" {
                return Ok(json!({"started":false}));
            }
            tx.execute("UPDATE tasks SET status='running',generation=generation+1 WHERE id=? AND status='queued'",[id])?;
            let generation: i64 =
                tx.query_row("SELECT generation FROM tasks WHERE id=?", [id], |r| {
                    r.get(0)
                })?;
            tx.commit()?;
            Ok(json!({"started":true,"task_id":id,"prompt":prompt,"generation":generation}))
        }
        "validate_worker" => {
            let id = p["worker_id"]
                .as_str()
                .ok_or_else(|| anyhow!("worker_id required"))?;
            let generation = p["generation"]
                .as_i64()
                .ok_or_else(|| anyhow!("generation required"))?;
            let ok:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND generation=? AND status IN ('running','waiting'))",params![id,generation],|r|r.get(0))?;
            Ok(json!({"valid":ok}))
        }
        "task_runtime" => {
            let id = p["task_id"]
                .as_str()
                .ok_or_else(|| anyhow!("task_id required"))?;
            let row: Option<(String, Option<String>)> = db
                .query_row(
                    "SELECT status,wait_request_id FROM tasks WHERE id=?",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .ok();
            let Some((status, wait_request_id)) = row else {
                return Err(anyhow!("task not found"));
            };
            Ok(json!({"status":status,"wait_request_id":wait_request_id}))
        }
        "task_status" => {
            let id = p["task_id"]
                .as_str()
                .ok_or_else(|| anyhow!("task_id required"))?;
            let mut s =
                db.prepare("SELECT id,status,result,anchor,generation FROM tasks WHERE id=?")?;
            let v=s.query_row([id],|r|Ok(json!({"task_id":r.get::<_,String>(0)?,"status":r.get::<_,String>(1)?,"result":serde_json::from_str::<Value>(&r.get::<_,String>(2)?).unwrap_or(Value::Null),"anchor":r.get::<_,Option<String>>(3)?,"generation":r.get::<_,i64>(4)?})))?;
            drop(s);
            let mut q=db.prepare("SELECT id,status FROM tasks WHERE owner_worker_id=? AND status IN ('queued','running','waiting') ORDER BY rowid")?;
            let unawaited: Vec<Value> = q
                .query_map([id], |r| {
                    Ok(json!({"task_id":r.get::<_,String>(0)?,"status":r.get::<_,String>(1)?}))
                })?
                .map(Result::unwrap)
                .collect();
            Ok(
                json!({"task_id":v["task_id"],"status":v["status"],"result":v["result"],"anchor":v["anchor"],"generation":v["generation"],"unawaited":unawaited}),
            )
        }
        "finish" => {
            let id = p["task_id"]
                .as_str()
                .ok_or_else(|| anyhow!("task_id required"))?;
            let status = p["status"].as_str().unwrap_or("needs_review");
            let result = p.get("result").cloned().unwrap_or(Value::Null);
            let text = serde_json::to_string(&result)?;
            let tx = db.transaction()?;
            let generation = p["generation"]
                .as_i64()
                .ok_or_else(|| anyhow!("generation required"))?;
            let changed=tx.execute(
                "UPDATE tasks SET status=?,result=?,wait_request_id=NULL WHERE id=? AND generation=? AND status IN ('running','waiting')",
                params![status, text, id, generation],
            )?;
            if changed == 0 {
                return Ok(json!({"stale":true}));
            }
            tx.execute("INSERT INTO events(task_id,status,result,anchor) SELECT id,status,result,anchor FROM tasks WHERE id=?",[id])?;
            let request_id: String =
                tx.query_row("SELECT request_id FROM tasks WHERE id=?", [id], |r| {
                    r.get(0)
                })?;
            let candidate:Option<String>=tx.query_row("SELECT id FROM tasks WHERE status='waiting' AND settled=1 AND wait_request_id=? ORDER BY rowid LIMIT 1",[request_id],|r|r.get(0)).ok();
            let resumable = if let Some(parent) = candidate {
                let claimed = tx.execute(
                    "UPDATE events SET claimed_by=? WHERE task_id=? AND claimed_by IS NULL",
                    params![parent, id],
                )?;
                if claimed == 1 {
                    tx.execute("UPDATE tasks SET status='running',wait_request_id=NULL,settled=0 WHERE id=? AND status='waiting' AND settled=1",[&parent])?;
                    vec![parent]
                } else {
                    vec![]
                }
            } else {
                vec![]
            };
            tx.commit()?;
            Ok(json!({"action":"finish","worker_id":id,"resume":resumable}))
        }
        "poll" => {
            let anchor = p["anchor"].as_i64().unwrap_or(0);
            let mut s=db.prepare("SELECT id,task_id,status,result,anchor FROM events WHERE id>? AND acked=0 ORDER BY id LIMIT 1")?;
            let row=s.query_row([anchor],|r|Ok(json!({"event":{"event_id":r.get::<_,i64>(0)?,"task_id":r.get::<_,String>(1)?,"status":r.get::<_,String>(2)?,"result":serde_json::from_str::<Value>(&r.get::<_,String>(3)?).unwrap_or(Value::Null),"anchor":r.get::<_,Option<String>>(4)?}})));
            Ok(row.unwrap_or(json!({"empty":true} )))
        }
        "ack" => {
            db.execute(
                "UPDATE events SET acked=1 WHERE id=?",
                [p["event_id"].as_i64().unwrap_or(-1)],
            )?;
            Ok(json!({"ok":true}))
        }
        "wait" => {
            let tx = db.transaction()?;
            let req_owned;
            let req = if let Some(req) = p["request_id"].as_str() {
                req
            } else if let Some(task) = p["task_id"].as_str() {
                req_owned =
                    tx.query_row("SELECT request_id FROM tasks WHERE id=?", [task], |r| {
                        r.get::<_, String>(0)
                    })?;
                &req_owned
            } else {
                let worker = p["worker_id"]
                    .as_str()
                    .ok_or_else(|| anyhow!("worker identity required"))?;
                let event:Option<String>=tx.query_row("SELECT t.request_id FROM events e JOIN tasks t ON t.id=e.task_id WHERE t.owner_worker_id=? AND e.acked=0 AND (e.claimed_by IS NULL OR e.claimed_by=?) ORDER BY e.id LIMIT 1",params![worker,worker],|r|r.get(0)).ok();
                let earliest=event.or_else(||tx.query_row("SELECT request_id FROM tasks WHERE owner_worker_id=? AND status IN ('queued','running','waiting') ORDER BY rowid LIMIT 1",[worker],|r|r.get(0)).ok());
                let Some(earliest) = earliest else {
                    tx.commit()?;
                    return Ok(json!({"empty":true}));
                };
                req_owned = earliest;
                &req_owned
            };
            let row:Option<(i64,String,String,String,Option<String>,Option<String>)>=tx.query_row("SELECT e.id,e.task_id,e.status,e.result,e.anchor,e.claimed_by FROM events e JOIN tasks t ON t.id=e.task_id WHERE t.request_id=? ORDER BY e.id DESC LIMIT 1",[req],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).ok();
            if let Some((event_id, task_id, status, result, anchor, claimed_by)) = row {
                if let Some(worker) = p["worker_id"].as_str() {
                    if claimed_by.as_deref().is_some_and(|claim| claim != worker) {
                        tx.commit()?;
                        return Ok(json!({"empty":true}));
                    }
                    tx.execute(
                        "UPDATE events SET claimed_by=? WHERE id=? AND claimed_by IS NULL",
                        params![worker, event_id],
                    )?;
                }
                tx.commit()?;
                return Ok(
                    json!({"event":{"event_id":event_id,"task_id":task_id,"status":status,"result":serde_json::from_str::<Value>(&result).unwrap_or(Value::Null),"anchor":anchor}}),
                );
            }
            if let (Some(worker), Some(generation)) =
                (p["worker_id"].as_str(), p["generation"].as_i64())
            {
                let valid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND generation=? AND status IN ('running','waiting'))",params![worker,generation],|r|r.get(0))?;
                if !valid {
                    return Err(anyhow!("stale worker"));
                }
                let child:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE request_id=? AND status IN ('queued','running','waiting'))",[req],|r|r.get(0))?;
                if !child {
                    return Ok(json!({"empty":true}));
                }
                tx.execute("UPDATE tasks SET status='waiting',wait_request_id=?,settled=0 WHERE id=? AND generation=?",params![req,worker,generation])?;
                tx.commit()?;
            } else {
                tx.commit()?;
            }
            Ok(json!({"waiting":true,"terminate":true}))
        }
        "settled" => {
            let id = p["worker_id"]
                .as_str()
                .ok_or_else(|| anyhow!("worker_id required"))?;
            let generation = p["generation"]
                .as_i64()
                .ok_or_else(|| anyhow!("generation required"))?;
            let result = p.get("result").cloned().unwrap_or(Value::Null);
            let outcome_status = p["status"].as_str().unwrap_or("completed");
            if !matches!(outcome_status, "completed" | "needs_review") {
                return Err(anyhow!("invalid settled status"));
            }
            let tx = db.transaction()?;
            let row:Option<(String,Option<String>,String)>=tx.query_row("SELECT status,wait_request_id,request_id FROM tasks WHERE id=? AND generation=?",params![id,generation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).ok();
            let Some((status, waiting_for, request_id)) = row else {
                return Ok(json!({"action":"stale","worker_id":id,"resume":[]}));
            };
            if status != "running" && status != "waiting" {
                return Ok(json!({"action":"stale","worker_id":id,"resume":[]}));
            }
            if let Some(waiting_for) = waiting_for {
                tx.execute(
                    "UPDATE tasks SET settled=1 WHERE id=? AND generation=?",
                    params![id, generation],
                )?;
                let terminal:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM events e JOIN tasks t ON t.id=e.task_id WHERE t.request_id=?)",[&waiting_for],|r|r.get(0))?;
                if terminal {
                    let claimed=tx.execute("UPDATE events SET claimed_by=? WHERE task_id=(SELECT id FROM tasks WHERE request_id=?) AND (claimed_by IS NULL OR claimed_by=?)",params![id,waiting_for,id])?;
                    if claimed == 0 {
                        tx.commit()?;
                        return Ok(json!({"action":"wait","worker_id":id,"resume":[]}));
                    }
                    tx.execute("UPDATE tasks SET status='running',wait_request_id=NULL,settled=0 WHERE id=? AND generation=?",params![id,generation])?;
                    tx.commit()?;
                    return Ok(json!({"action":"resume","worker_id":id,"resume":[id]}));
                }
                tx.commit()?;
                return Ok(json!({"action":"wait","worker_id":id,"resume":[]}));
            }
            let mut q=tx.prepare("SELECT id,status FROM tasks WHERE owner_worker_id=? AND status IN ('queued','running','waiting') ORDER BY rowid")?;
            let unawaited: Vec<Value> = q
                .query_map([id], |r| {
                    Ok(json!({"task_id":r.get::<_,String>(0)?,"status":r.get::<_,String>(1)?}))
                })?
                .map(Result::unwrap)
                .collect();
            drop(q);
            let final_status = if outcome_status == "needs_review" {
                "needs_review"
            } else if unawaited.is_empty() {
                "completed"
            } else {
                "completed_with_unawaited"
            };
            let final_result = if outcome_status == "needs_review" {
                if let Some(mut diagnostic) = result.as_object().cloned() {
                    diagnostic.insert("unawaited".into(), json!(unawaited));
                    Value::Object(diagnostic)
                } else {
                    json!({"reason":result,"unawaited":unawaited})
                }
            } else if unawaited.is_empty() {
                result
            } else {
                json!({"assistant_result":result,"unawaited":unawaited})
            };
            let changed=tx.execute("UPDATE tasks SET status=?,result=?,settled=1 WHERE id=? AND generation=? AND status='running'",params![final_status,serde_json::to_string(&final_result)?,id,generation])?;
            if changed == 0 {
                return Ok(json!({"action":"stale","worker_id":id,"resume":[]}));
            }
            tx.execute("INSERT INTO events(task_id,status,result,anchor) SELECT id,status,result,anchor FROM tasks WHERE id=?",[id])?;
            let candidate:Option<String>=tx.query_row("SELECT id FROM tasks WHERE status='waiting' AND settled=1 AND wait_request_id=? ORDER BY rowid LIMIT 1",[request_id],|r|r.get(0)).ok();
            let resumable = if let Some(parent) = candidate {
                let claimed = tx.execute(
                    "UPDATE events SET claimed_by=? WHERE task_id=? AND claimed_by IS NULL",
                    params![parent, id],
                )?;
                if claimed == 1 {
                    tx.execute("UPDATE tasks SET status='running',wait_request_id=NULL,settled=0 WHERE id=? AND status='waiting' AND settled=1",[&parent])?;
                    vec![parent]
                } else {
                    vec![]
                }
            } else {
                vec![]
            };
            tx.commit()?;
            Ok(json!({"action":"finish","worker_id":id,"resume":resumable}))
        }
        "cancel" => {
            let id = p["task_id"]
                .as_str()
                .ok_or_else(|| anyhow!("task_id required"))?;
            let tx = db.transaction()?;
            let row: Option<(String, i64, String)> = tx
                .query_row(
                    "SELECT status,generation,request_id FROM tasks WHERE id=?",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .ok();
            let Some((status, generation, _)) = row else {
                return Ok(json!({"cancelled":false,"status":"unknown"}));
            };
            if !matches!(status.as_str(), "queued" | "running" | "waiting") {
                return Ok(json!({"cancelled":false,"status":status}));
            }
            let result = json!({"error":"cancelled by caller"});
            tx.execute("UPDATE tasks SET status='needs_review',result=?,generation=generation+1,wait_request_id=NULL WHERE id=?",params![serde_json::to_string(&result)?,id])?;
            tx.execute("INSERT INTO events(task_id,status,result,anchor) SELECT id,status,result,anchor FROM tasks WHERE id=?",[id])?;
            let request_id: String =
                tx.query_row("SELECT request_id FROM tasks WHERE id=?", [id], |r| {
                    r.get(0)
                })?;
            let parent:Option<String>=tx.query_row("SELECT id FROM tasks WHERE status='waiting' AND settled=1 AND wait_request_id=? ORDER BY rowid LIMIT 1",[request_id],|r|r.get(0)).ok();
            let resume = if let Some(parent) = parent {
                let claimed = tx.execute(
                    "UPDATE events SET claimed_by=? WHERE task_id=? AND claimed_by IS NULL",
                    params![parent, id],
                )?;
                if claimed == 1 {
                    tx.execute("UPDATE tasks SET status='running',wait_request_id=NULL,settled=0 WHERE id=?",[&parent])?;
                    vec![parent]
                } else {
                    vec![]
                }
            } else {
                vec![]
            };
            tx.commit()?;
            Ok(
                json!({"action":"cancel","cancelled":true,"worker_id":id,"generation":generation,"resume":resume}),
            )
        }
        "recover" => {
            let tx = db.transaction()?;
            let active: Vec<(String, String, String, Option<String>, i64)> = {
                let mut q=tx.prepare("SELECT id,request_id,status,wait_request_id,generation FROM tasks WHERE status IN ('queued','running','waiting') ORDER BY rowid")?;
                let rows = q
                    .query_map([], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                    })?
                    .map(Result::unwrap)
                    .collect();
                rows
            };
            for (id, request_id, old_status, wait_request_id, old_generation) in active {
                let child_events: Vec<Value> = {
                    let mut q=tx.prepare("SELECT e.id,e.task_id,e.status,e.acked,e.claimed_by,e.result FROM events e JOIN tasks t ON t.id=e.task_id WHERE (e.claimed_by=? OR (?<>'' AND t.request_id=?)) AND e.acked=0 ORDER BY e.id")?;
                    let waiting = wait_request_id.as_deref().unwrap_or("");
                    let rows=q.query_map(params![id,waiting,waiting],|r|Ok(json!({"event_id":r.get::<_,i64>(0)?,"task_id":r.get::<_,String>(1)?,"status":r.get::<_,String>(2)?,"acked":r.get::<_,i64>(3)?!=0,"claimed_by":r.get::<_,Option<String>>(4)?,"result":serde_json::from_str::<Value>(&r.get::<_,String>(5)?).unwrap_or(Value::Null)})))?.map(Result::unwrap).collect();
                    rows
                };
                let result = json!({"reason":"daemon restarted while task outcome was uncertain; no prompt was replayed","recovered_status":old_status,"previous_generation":old_generation,"wait_request_id":wait_request_id,"unacknowledged_events":child_events});
                tx.execute("UPDATE tasks SET status='needs_review',result=?,generation=generation+1,wait_request_id=NULL,settled=0 WHERE id=?",params![serde_json::to_string(&result)?,id])?;
                tx.execute("INSERT INTO events(task_id,status,result,anchor) SELECT id,status,result,anchor FROM tasks WHERE id=?",[id])?;
                let _ = request_id;
            }
            tx.commit()?;
            Ok(json!({"recovered":true}))
        }
        _ => Err(anyhow!("unknown method")),
    }
}
async fn db(tx: &mpsc::Sender<DbOp>, m: &str, p: Value) -> Result<Value> {
    let (send, recv) = oneshot::channel();
    tx.send(DbOp::Call(m.into(), p, send)).await?;
    recv.await?.map_err(anyhow::Error::msg)
}
async fn client(
    stream: UnixStream,
    tx: mpsc::Sender<DbOp>,
    token: String,
    worker: String,
    cwd: PathBuf,
    socket: PathBuf,
    workers: Workers,
) -> Result<()> {
    let (r, mut w) = stream.into_split();
    let mut lines = BufReader::new(r).lines();
    let mut authorized = false;
    let mut role: Option<String> = None;
    let mut identity: Option<(String, i64)> = None;
    while let Some(line) = lines.next_line().await? {
        let req: Request = match serde_json::from_str(&line) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let p = req.params;
        let result = if !authorized {
            if req.method == "hello" && matches!(p["role"].as_str(), Some("frontend" | "worker")) {
                let valid_worker = if p["role"] == "worker" {
                    let id = p["worker_id"].as_str().unwrap_or_default();
                    let generation = p["generation"].as_str().and_then(|v| v.parse::<i64>().ok());
                    let identity_valid = if let Some(generation) = generation {
                        let expected = worker_token(&token, id, generation)?;
                        p["token"].as_str() == Some(expected.as_str())
                    } else {
                        false
                    };
                    identity_valid
                        && db(
                            &tx,
                            "validate_worker",
                            json!({"worker_id":id,"generation":generation}),
                        )
                        .await
                        .map(|v| v["valid"] == true)
                        .unwrap_or(false)
                } else {
                    p["token"] == token
                };
                if !valid_worker {
                    Err("stale worker identity".into())
                } else {
                    if p["role"] == "worker" {
                        identity = Some((
                            p["worker_id"].as_str().unwrap_or_default().to_owned(),
                            p["generation"]
                                .as_str()
                                .and_then(|v| v.parse().ok())
                                .unwrap_or_default(),
                        ));
                    }
                    role = p["role"].as_str().map(str::to_owned);
                    authorized = true;
                    Ok(json!({"ok":true}))
                }
            } else {
                Err("unauthorized".into())
            }
        } else {
            let mut auth = json!({"role":role,"method":req.method});
            if let Some((id, generation)) = &identity {
                auth["worker_id"] = json!(id);
                auth["generation"] = json!(generation);
            }
            if let Some(v) = p.get("task_id") {
                auth["task_id"] = v.clone();
            }
            if let Some(v) = p.get("request_id") {
                auth["request_id"] = v.clone();
            }
            if let Some(v) = p.get("event_id") {
                auth["event_id"] = v.clone();
            }
            let permitted = db(&tx, "authorize", auth)
                .await
                .map(|v| v["valid"] == true)
                .unwrap_or(false);
            if !permitted {
                Err("method not authorized for this connection role or generation".into())
            } else {
                match req.method.as_str() {
                    "delegate" | "task_status" | "wait" | "cancel" | "ack" | "poll" | "settled" => {
                        let method = req.method.clone();
                        let mut params = p.clone();
                        if method == "delegate" {
                            if let Some((id, generation)) = &identity {
                                params["worker_id"] = json!(id);
                                params["generation"] = json!(generation);
                            } else if let Some(obj) = params.as_object_mut() {
                                obj.remove("worker_id");
                                obj.remove("generation");
                            }
                        }
                        if method == "wait" {
                            if let Some((id, generation)) = &identity {
                                params["worker_id"] = json!(id);
                                params["generation"] = json!(generation);
                            }
                        }
                        if method == "settled" {
                            let Some((id, generation)) = identity.clone() else {
                                return Err(anyhow!("worker identity required"));
                            };
                            params["worker_id"] = json!(id);
                            params["generation"] = json!(generation);
                        }
                        let mut call = json!({"role":role,"method":method,"params":params});
                        if let Some((id, generation)) = &identity {
                            call["worker_id"] = json!(id);
                            call["generation"] = json!(generation);
                        }
                        let result = db(&tx, "authorized_call", call)
                            .await
                            .map_err(|e| e.to_string());
                        if method == "delegate" {
                            if let Ok(ref value) = result {
                                if let Some(task_id) = value["task_id"].as_str() {
                                    let tx = tx.clone();
                                    let cwd = cwd.clone();
                                    let token = token.clone();
                                    let scope = worker.clone();
                                    let socket = socket.clone();
                                    let task = task_id.to_owned();
                                    let workers = workers.clone();
                                    tokio::spawn(async move {
                                        let _ =
                                            run_task(tx, cwd, token, scope, socket, task, workers)
                                                .await;
                                    });
                                }
                            }
                        }
                        if method == "settled" || method == "cancel" {
                            if let Ok(ref value) = result {
                                dispatch(value, &workers).await;
                            }
                        }
                        result
                    }
                    _ => Err("unknown method".into()),
                }
            }
        };
        let response = match result {
            Ok(v) => json!({"jsonrpc":"2.0","id":req.id,"result":v}),
            Err(e) => json!({"jsonrpc":"2.0","id":req.id,"error":{"code":-32000,"message":e}}),
        };
        w.write_all(serde_json::to_string(&response)?.as_bytes())
            .await?;
        w.write_all(b"\n").await?;
    }
    Ok(())
}
async fn dispatch(value: &Value, workers: &Workers) {
    let ids = value["resume"].as_array().cloned().unwrap_or_default();
    let map = workers.lock().await;
    for id in ids.iter().filter_map(Value::as_str) {
        if let Some(sender) = map.get(id) {
            let command = if matches!(value["action"].as_str(), Some("finish" | "stale"))
                && value["worker_id"] == id
            {
                WorkerCommand::Finish
            } else if value["action"] == "cancel" && value["worker_id"] == id {
                WorkerCommand::Cancel
            } else {
                WorkerCommand::Prompt("A task you were waiting for has settled. Call wait again with its original request_id to consume the result.".into())
            };
            let _ = sender.send(command);
        }
    }
    if matches!(value["action"].as_str(), Some("finish" | "stale"))
        && !ids
            .iter()
            .any(|id| id.as_str() == value["worker_id"].as_str())
    {
        if let Some(id) = value["worker_id"].as_str() {
            if let Some(sender) = map.get(id) {
                let _ = sender.send(WorkerCommand::Finish);
            }
        }
    }
    if value["action"] == "cancel" {
        if let Some(id) = value["worker_id"].as_str() {
            if !ids.iter().any(|x| x.as_str() == Some(id)) {
                if let Some(sender) = map.get(id) {
                    let _ = sender.send(WorkerCommand::Cancel);
                }
            }
        }
    }
}
async fn run_task(
    tx: mpsc::Sender<DbOp>,
    cwd: PathBuf,
    token: String,
    scope: String,
    socket: PathBuf,
    id: String,
    workers: Workers,
) -> Result<()> {
    let task = id.clone();
    let actor = tx.clone();
    let outcome = run_task_inner(
        tx.clone(),
        cwd,
        token,
        scope,
        socket,
        id.clone(),
        workers.clone(),
    )
    .await;
    if let Err(error) = &outcome {
        if let Ok(status) = db(&actor, "task_status", json!({"task_id":task})).await {
            if status["status"] == "running" || status["status"] == "waiting" {
                let generation = status["generation"].as_i64().unwrap_or_default();
                if let Ok(value)=db(&actor,"finish",json!({"task_id":task,"generation":generation,"status":"needs_review","result":{"reason":"Pi worker supervisor failed","error":safe_error(&error.to_string()),"task_id":task,"generation":generation}})).await {dispatch(&value,&workers).await;}
            }
        }
    }
    workers.lock().await.remove(&id);
    outcome
}
async fn run_task_inner(
    tx: mpsc::Sender<DbOp>,
    cwd: PathBuf,
    token: String,
    scope: String,
    socket: PathBuf,
    id: String,
    workers: Workers,
) -> Result<()> {
    let started = db(&tx, "start_task", json!({"task_id":id})).await?;
    if started["started"] != true {
        return Ok(());
    }
    let generation = started["generation"].as_i64().unwrap_or(1);
    let bridge = env::var_os("DOKANA_WORKER_EXTENSION")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("extensions/worker-bridge.ts")
        });
    let mut cmd = Command::new(env::var_os("DOKANA_PI").unwrap_or_else(|| "pi".into()));
    cmd.current_dir(cwd)
        .arg("--mode")
        .arg("rpc")
        .arg("--no-extensions")
        .arg("-e")
        .arg(bridge)
        .arg("--no-builtin-tools")
        .arg("--no-mcp")
        .arg("--no-skills")
        .arg("--no-prompt-templates")
        .arg("--no-themes")
        .arg("--no-context-files")
        .arg("--no-approve")
        .env("DOKANA_SOCKET", socket)
        .env("DOKANA_TOKEN", worker_token(&token, &id, generation)?)
        .env("DOKANA_WORKER_ID", &id)
        .env("DOKANA_GENERATION", generation.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd.arg("--model")
        .arg(env::var_os("DOKANA_MODEL").unwrap_or_else(|| "kimi-coding/kimi-for-coding".into()));
    let parent_pid = unsafe { libc::getpid() };
    use std::os::unix::process::CommandExt;
    unsafe {
        cmd.as_std_mut().pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            if libc::getppid() != parent_pid {
                return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
            }
            Ok(())
        });
    }
    cmd.kill_on_drop(true);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return Err(e.into());
        }
    };
    let pid = child.id();
    let stderr_log = std::sync::Arc::new(Mutex::new(Vec::<String>::new()));
    if let Some(stderr) = child.stderr.take() {
        let stderr_log = stderr_log.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = safe_error(&line);
                let mut log = stderr_log.lock().await;
                if log.len() == 8 {
                    log.remove(0);
                }
                log.push(line);
            }
        });
    }
    let mut input = child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("worker stdin unavailable"))?;
    let mut output = BufReader::new(
        child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("worker stdout unavailable"))?,
    )
    .lines();
    let (sender, mut commands) = mpsc::unbounded_channel();
    workers.lock().await.insert(id.clone(), sender);
    let mut sequence = 0u64;
    let mut prompt_id: Option<String> = None;
    let first = WorkerCommand::Prompt(started["prompt"].as_str().unwrap_or_default().to_owned());
    let mut last_assistant: Option<Value> = None;
    let mut pending_finish: Option<(String, Value)> = None;
    let mut command = Some(first);
    let mut finished = false;
    let mut cancelled = false;
    while !finished {
        if let Some(next) = command.take() {
            match next {
                WorkerCommand::Prompt(message) => {
                    last_assistant = None;
                    sequence += 1;
                    let request_id = format!("dokana-prompt-{sequence}");
                    prompt_id = Some(request_id.clone());
                    let frame = json!({"id":request_id,"type":"prompt","message":message});
                    input
                        .write_all(serde_json::to_string(&frame)?.as_bytes())
                        .await?;
                    input.write_all(b"\n").await?;
                    input.flush().await?;
                }
                WorkerCommand::Finish => {
                    finished = true;
                    continue;
                }
                WorkerCommand::Cancel => {
                    child.start_kill()?;
                    cancelled = true;
                    finished = true;
                    continue;
                }
            }
        }
        tokio::select! {
            line=output.next_line()=>match line? {
                Some(line)=>if let Ok(event)=serde_json::from_str::<Value>(&line) {
                    if event["type"]=="response" && prompt_id.as_deref()==event["id"].as_str() {
                        prompt_id=None;
                        if event["success"]!=true {return Err(anyhow!("Pi rejected prompt command: {}",safe_error(event["error"].as_str().unwrap_or("unknown RPC error"))))}
                        if event["data"]["disposition"]!="started" {return Err(anyhow!("Pi prompt was not started (disposition {})",event["data"]["disposition"].as_str().unwrap_or("missing")))}
                    }
                    if event["type"]=="message_end" && event["message"]["role"]=="assistant" {
                        last_assistant=Some(event["message"].clone());
                    }
                    if event["type"]=="agent_settled" {
                        let diagnostic=stderr_log.lock().await.clone();
                        let (status,result)=pi_result(last_assistant.as_ref(),event["aborted"]==true,&id,generation,pid,&diagnostic);
                        let runtime=db(&tx,"task_runtime",json!({"task_id":id})).await?;
                        if runtime["wait_request_id"].as_str().is_some() {
                            let value=db(&tx,"settled",json!({"worker_id":id,"generation":generation,"status":status,"result":result})).await?;
                            dispatch(&value,&workers).await;
                            if value["action"]=="stale" {finished=true;}
                        } else {
                            pending_finish=Some((status,result));
                            finished=true;
                        }
                    }
                },
                None=>{
                    let status=child.wait().await?;
                    let stderr=stderr_log.lock().await.join(" | ");
                    return Err(anyhow!("Pi worker {:?} RPC stdout closed (exit code {:?}); stderr: {}",pid,status.code(),if stderr.is_empty(){"<empty>"}else{&stderr}));
                },
            },
            next=commands.recv()=>match next {
                Some(next)=>command=Some(next),
                None=>return Err(anyhow!("worker runtime was disconnected")),
            }
        }
    }
    drop(input);
    let status = tokio::time::timeout(std::time::Duration::from_secs(10), child.wait())
        .await
        .map_err(|_| anyhow!("Pi worker {:?} did not exit after RPC stdin closed", pid))??;
    if cancelled {
        return Ok(());
    }
    if !status.success() {
        let stderr = stderr_log.lock().await.join(" | ");
        return Err(anyhow!(
            "Pi worker {:?} exited with status {:?}; stderr: {}",
            pid,
            status.code(),
            if stderr.is_empty() {
                "<empty>"
            } else {
                &stderr
            }
        ));
    }
    if let Some((final_status, mut result)) = pending_finish {
        if let Some(details) = result.as_object_mut() {
            details.insert("process_exit_code".into(), json!(status.code()));
            if final_status == "needs_review" {
                details.insert("stderr".into(), json!(stderr_log.lock().await.clone()));
            }
        }
        let value = db(
            &tx,
            "settled",
            json!({"worker_id":id,"generation":generation,"status":final_status,"result":result}),
        )
        .await?;
        dispatch(&value, &workers).await;
    }
    let _ = (scope, generation);
    Ok(())
}
async fn serve(cwd: PathBuf, session: String) -> Result<()> {
    let scope = scope(&cwd, &session)?;
    let base = env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")))
        .unwrap_or(env::temp_dir())
        .join("dokana")
        .join(&scope);
    std::fs::create_dir_all(&base)?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700))?;
    // Unix socket paths are capped near 108 bytes; keep the long state path out of it.
    let sock = env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(env::temp_dir)
        .join(format!("dokana-{scope}.sock"));
    if env::var_os("DOKANA_DAEMON").is_none() {
        if sock.exists() {
            if UnixStream::connect(&sock).await.is_ok() {
                let token = std::fs::read_to_string(base.join("token"))?;
                println!("{}", json!({"socket":sock,"token":token.trim()}));
                return Ok(());
            }
        }
        let exe = env::current_exe()?;
        Command::new(exe)
            .arg("serve")
            .arg("--cwd")
            .arg(&cwd)
            .arg("--session")
            .arg(&session)
            .env("DOKANA_DAEMON", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        for _ in 0..100 {
            if sock.exists() {
                if let Ok(token) = std::fs::read_to_string(base.join("token")) {
                    if UnixStream::connect(&sock).await.is_ok() {
                        println!("{}", json!({"socket":sock,"token":token.trim()}));
                        return Ok(());
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        return Err(anyhow!("daemon did not become ready"));
    }
    let lock = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .open(base.join("daemon.lock"))
        .context("open daemon lock")?;
    use std::os::fd::AsRawFd;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(anyhow!("scope daemon already running"));
    }
    if sock.exists() {
        std::fs::remove_file(&sock)?;
    }
    let mut random = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
    use std::io::Read;
    let token = hex::encode(random);
    std::fs::write(base.join("token"), &token)?;
    std::fs::set_permissions(base.join("token"), std::fs::Permissions::from_mode(0o600))?;
    // One blocking SQLite actor; Tokio connections hand it serialized operations.
    let workers: Workers = std::sync::Arc::new(Mutex::new(std::collections::HashMap::new()));
    let (dbtx, mut dbrx) = mpsc::channel(256);
    let (stdtx, stdrx) = std_mpsc::channel();
    std::thread::spawn(move || db_actor(base.join("journal.sqlite"), stdrx));
    tokio::spawn(async move {
        while let Some(op) = dbrx.recv().await {
            if stdtx.send(op).is_err() {
                break;
            }
        }
    });
    db(&dbtx, "recover", json!({})).await?;
    let listener = UnixListener::bind(&sock)?;
    std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(0o600))?;
    let t = token.clone();
    let w = scope.clone();
    let _lock = lock;
    loop {
        let (stream, _) = listener.accept().await?;
        let tx = dbtx.clone();
        let token = t.clone();
        let worker = w.clone();
        let cwd = cwd.clone();
        let sock = sock.clone();
        let workers = workers.clone();
        tokio::spawn(async move {
            let _ = client(stream, tx, token, worker, cwd, sock, workers).await;
        });
    }
}
#[tokio::main]
async fn main() -> Result<()> {
    let mut a = env::args().skip(1);
    match a.next().as_deref() {
        Some("serve") => {
            let mut cwd = None;
            let mut session = None;
            while let Some(k) = a.next() {
                match k.as_str() {
                    "--cwd" => cwd = a.next().map(PathBuf::from),
                    "--session" => session = a.next(),
                    _ => return Err(anyhow!("unknown argument {k}")),
                }
            }
            serve(
                cwd.ok_or_else(|| anyhow!("--cwd required"))?,
                session.ok_or_else(|| anyhow!("--session required"))?,
            )
            .await
        }
        _ => Err(anyhow!(
            "usage: dokana-engine serve --cwd PATH --session ID"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,request_id TEXT UNIQUE NOT NULL,prompt TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL DEFAULT 'null',anchor TEXT,generation INTEGER NOT NULL DEFAULT 0,wait_request_id TEXT,settled INTEGER NOT NULL DEFAULT 0,owner_worker_id TEXT); CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,task_id TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL,anchor TEXT,acked INTEGER NOT NULL DEFAULT 0,claimed_by TEXT);").unwrap();
        db
    }
    fn add_task(
        db: &Connection,
        id: &str,
        request: &str,
        status: &str,
        generation: i64,
        owner: Option<&str>,
    ) {
        db.execute("INSERT INTO tasks(id,request_id,prompt,status,generation,owner_worker_id) VALUES(?,?,?, ?,?,?)",params![id,request,"work",status,generation,owner]).unwrap();
    }
    fn call(db: &mut Connection, method: &str, p: Value) -> Value {
        db_call(db, method, &p).unwrap()
    }
    fn started(db: &mut Connection, id: &str, request: &str, owner: Option<&str>) -> i64 {
        add_task(db, id, request, "queued", 0, owner);
        let v = call(db, "start_task", json!({"task_id":id}));
        v["generation"].as_i64().unwrap()
    }

    #[test]
    fn delegate_is_idempotent_and_rejects_cross_worker_request_replay() {
        let mut db = db();
        let params = json!({"request_id":"stable","prompt":"one","worker_id":"parent"});
        let first = call(&mut db, "delegate", params.clone());
        let again = call(
            &mut db,
            "delegate",
            json!({"request_id":"stable","prompt":"different","worker_id":"parent"}),
        );
        assert_eq!(first["task_id"], again["task_id"]);
        assert!(db_call(
            &mut db,
            "delegate",
            &json!({"request_id":"stable","prompt":"x","worker_id":"other"})
        )
        .is_err());
        assert_eq!(
            db.query_row("SELECT count(*) FROM tasks", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }

    #[test]
    fn worker_capabilities_are_bound_to_worker_and_generation() {
        let root = hex::encode([7u8; 32]);
        let first = worker_token(&root, "worker-a", 4).unwrap();
        assert_ne!(first, root);
        assert_ne!(first, worker_token(&root, "worker-b", 4).unwrap());
        assert_ne!(first, worker_token(&root, "worker-a", 5).unwrap());
    }

    #[test]
    fn pi_final_message_requires_stop_and_nonempty_text() {
        let message = json!({"role":"assistant","provider":"local","model":"safe","stopReason":"stop","content":[{"type":"thinking","thinking":"private reasoning"},{"type":"text","text":"Final report"}]});
        let (status, result) = pi_result(Some(&message), false, "task", 7, Some(42), &[]);
        assert_eq!(status, "completed");
        assert_eq!(result, "Final report");
    }

    #[test]
    fn pi_error_empty_thinking_tool_and_abort_are_not_success() {
        for message in [
            json!({"role":"assistant","stopReason":"stop","content":[]}),
            json!({"role":"assistant","stopReason":"stop","content":[{"type":"thinking","thinking":"private"}]}),
            json!({"role":"assistant","stopReason":"toolUse","content":[{"type":"toolCall","name":"bash"}]}),
            json!({"role":"assistant","stopReason":"error","errorMessage":"400: provider rejected request","content":[]}),
        ] {
            let (status, result) = pi_result(
                Some(&message),
                false,
                "task",
                7,
                Some(42),
                &["authorization: Bearer secret".into()],
            );
            assert_eq!(status, "needs_review");
            assert_eq!(result["task_id"], "task");
            assert_eq!(result["generation"], 7);
            assert_eq!(result["worker_pid"], 42);
            assert!(
                !result.to_string().contains("secret"),
                "secret leaked: {result}"
            );
        }
        let (status, result) = pi_result(None, true, "task", 8, None, &[]);
        assert_eq!(status, "needs_review");
        assert_eq!(result["aborted"], true);
        let redacted = safe_error(
            r#"{"apiKey":"secret-one","access_token": "secret-two", "message":"safe"} Bearer secret-three"#,
        );
        assert!(
            !redacted.contains("secret-one")
                && !redacted.contains("secret-two")
                && !redacted.contains("secret-three"),
            "{redacted}"
        );
        assert!(redacted.contains("safe"));
    }

    #[test]
    fn wait_without_selector_takes_earliest_unacked_child_event() {
        let mut db = db();
        let generation = started(&mut db, "parent", "p", None);
        started(&mut db, "first", "first-request", Some("parent"));
        started(&mut db, "second", "second-request", Some("parent"));
        call(
            &mut db,
            "finish",
            json!({"task_id":"first","generation":1,"status":"completed","result":"one"}),
        );
        call(
            &mut db,
            "finish",
            json!({"task_id":"second","generation":1,"status":"completed","result":"two"}),
        );
        let first = call(
            &mut db,
            "wait",
            json!({"worker_id":"parent","generation":generation}),
        );
        assert_eq!(first["event"]["task_id"], "first");
        call(
            &mut db,
            "ack",
            json!({"event_id":first["event"]["event_id"]}),
        );
        let second = call(
            &mut db,
            "wait",
            json!({"worker_id":"parent","generation":generation}),
        );
        assert_eq!(second["event"]["task_id"], "second");
    }

    #[test]
    fn recovery_is_durable_across_database_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.sqlite");
        {
            let mut db = Connection::open(&path).unwrap();
            db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,request_id TEXT UNIQUE NOT NULL,prompt TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL DEFAULT 'null',anchor TEXT,generation INTEGER NOT NULL DEFAULT 0,wait_request_id TEXT,settled INTEGER NOT NULL DEFAULT 0,owner_worker_id TEXT); CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,task_id TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL,anchor TEXT,acked INTEGER NOT NULL DEFAULT 0,claimed_by TEXT);").unwrap();
            add_task(&db, "uncertain", "request", "running", 8, None);
            call(&mut db, "recover", json!({}));
        }
        let mut db = Connection::open(&path).unwrap();
        assert_eq!(
            call(&mut db, "task_status", json!({"task_id":"uncertain"}))["status"],
            "needs_review"
        );
        call(&mut db, "recover", json!({}));
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM events WHERE task_id='uncertain'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
    }

    #[test]
    fn recovery_reconciles_claimed_unacked_result_with_event_and_generation() {
        let mut db = db();
        started(&mut db, "parent", "parent-req", None);
        started(&mut db, "child", "child-req", Some("parent"));
        call(
            &mut db,
            "wait",
            json!({"worker_id":"parent","generation":1,"request_id":"child-req"}),
        );
        db.execute("INSERT INTO events(task_id,status,result,acked,claimed_by) VALUES('child','completed','\"evidence\"',0,'parent')",[]).unwrap();
        let recovered = call(&mut db, "recover", json!({}));
        assert_eq!(recovered["recovered"], true);
        let parent = call(&mut db, "task_status", json!({"task_id":"parent"}));
        assert_eq!(parent["status"], "needs_review");
        assert_eq!(parent["generation"], 2);
        let evidence = &parent["result"]["unacknowledged_events"][0];
        assert_eq!(evidence["task_id"], "child");
        assert_eq!(evidence["claimed_by"], "parent");
        assert_eq!(evidence["acked"], false);
        assert!(evidence["event_id"].as_i64().is_some());
        assert_eq!(evidence["result"], "evidence");
    }

    #[test]
    fn wait_is_immediate_and_child_completion_resumes_same_parent_generation() {
        let mut db = db();
        let pg = started(&mut db, "parent", "parent-req", None);
        let _cg = started(&mut db, "child", "child-req", Some("parent"));
        let pending = call(
            &mut db,
            "wait",
            json!({"worker_id":"parent","generation":pg,"request_id":"child-req"}),
        );
        assert_eq!(pending, json!({"waiting":true,"terminate":true}));
        let settled = call(
            &mut db,
            "settled",
            json!({"worker_id":"parent","generation":pg,"result":"paused"}),
        );
        assert_eq!(settled["action"], "wait");
        let finish = call(
            &mut db,
            "finish",
            json!({"task_id":"child","generation":1,"status":"completed","result":"child result"}),
        );
        assert_eq!(finish["resume"][0], "parent");
        assert_eq!(
            call(&mut db, "task_status", json!({"task_id":"parent"}))["status"],
            "running"
        );
        let result = call(
            &mut db,
            "wait",
            json!({"worker_id":"parent","generation":pg,"request_id":"child-req"}),
        );
        assert_eq!(result["event"]["result"], "child result");
        assert_eq!(
            call(
                &mut db,
                "wait",
                json!({"worker_id":"parent","generation":pg,"request_id":"child-req"})
            )["event"]["event_id"],
            result["event"]["event_id"]
        );
        let claim: String = db
            .query_row("SELECT claimed_by FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(claim, "parent");
    }

    #[test]
    fn child_terminal_before_parent_settled_is_rechecked_and_atomically_claimed() {
        let mut db = db();
        let pg = started(&mut db, "parent", "p", None);
        started(&mut db, "child", "c", Some("parent"));
        assert_eq!(
            call(
                &mut db,
                "wait",
                json!({"worker_id":"parent","generation":pg,"request_id":"c"})
            )["waiting"],
            true
        );
        assert!(call(
            &mut db,
            "finish",
            json!({"task_id":"child","generation":1,"status":"completed","result":"done"})
        )["resume"]
            .as_array()
            .unwrap()
            .is_empty());
        let result = call(
            &mut db,
            "settled",
            json!({"worker_id":"parent","generation":pg,"result":"continued"}),
        );
        assert_eq!(result["action"], "resume");
        assert_eq!(result["resume"][0], "parent");
        assert_eq!(
            db.query_row("SELECT claimed_by FROM events", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "parent"
        );
    }

    #[test]
    fn recovery_is_transactional_idempotent_and_never_requeues_uncertain_work() {
        let mut db = db();
        add_task(&db, "queued", "rq", "queued", 0, None);
        add_task(&db, "running", "rr", "running", 1, None);
        add_task(&db, "waiting", "rw", "waiting", 1, None);
        call(&mut db, "recover", json!({}));
        call(&mut db, "recover", json!({}));
        assert_eq!(db.query_row("SELECT count(*) FROM tasks WHERE status='queued' OR status='running' OR status='waiting'",[],|r|r.get::<_,i64>(0)).unwrap(),0);
        assert_eq!(
            db.query_row("SELECT count(*) FROM events", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            3
        );
        assert_eq!(
            call(&mut db, "wait", json!({"request_id":"rr"}))["event"]["status"],
            "needs_review"
        );
    }

    #[test]
    fn authorization_is_role_scoped_and_cancel_fences_worker_generation() {
        let mut db = db();
        let pg = started(&mut db, "parent", "p", None);
        started(&mut db, "child", "c", Some("parent"));
        let auth = |method: &str, task: &str| json!({"role":"worker","worker_id":"parent","generation":pg,"method":method,"task_id":task});
        assert_eq!(
            call(&mut db, "authorize", auth("cancel", "child"))["valid"],
            true
        );
        assert_eq!(
            call(&mut db, "authorize", auth("cancel", "other"))["valid"],
            false
        );
        assert_eq!(
            call(
                &mut db,
                "authorize",
                json!({"role":"worker","worker_id":"parent","generation":pg,"method":"poll"})
            )["valid"],
            false
        );
        assert_eq!(
            call(
                &mut db,
                "authorize",
                json!({"role":"frontend","method":"settled"})
            )["valid"],
            false
        );
        assert_eq!(
            call(
                &mut db,
                "authorize",
                json!({"role":"frontend","method":"poll"})
            )["valid"],
            true
        );
        assert_eq!(
            call(&mut db, "cancel", json!({"task_id":"child"}))["cancelled"],
            true
        );
        assert_eq!(
            call(
                &mut db,
                "authorize",
                json!({"role":"worker","worker_id":"child","generation":1,"method":"settled"})
            )["valid"],
            false
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM events WHERE task_id='child' AND status='needs_review'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
    }

    #[test]
    fn early_settled_parent_exposes_unawaited_child_state() {
        let mut db = db();
        let pg = started(&mut db, "parent", "p", None);
        add_task(&db, "child", "c", "queued", 0, Some("parent"));
        let terminal = call(
            &mut db,
            "settled",
            json!({"worker_id":"parent","generation":pg,"result":"parent done"}),
        );
        assert_eq!(terminal["action"], "finish");
        let state = call(&mut db, "task_status", json!({"task_id":"parent"}));
        assert_eq!(state["status"], "completed_with_unawaited");
        assert_eq!(state["result"]["unawaited"][0]["task_id"], "child");
        assert_eq!(state["unawaited"][0]["status"], "queued");
        assert_eq!(
            db.query_row(
                "SELECT status FROM events WHERE task_id='parent'",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "completed_with_unawaited"
        );
    }
}
