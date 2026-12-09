use crate::live::Registry;
use anyhow::{anyhow, ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

type HistoryCheck<'a> = dyn Fn(&str) -> Result<(String, String)> + 'a;

#[cfg(test)]
pub(crate) fn db_call(db: &mut Connection, method: &str, p: &Value) -> Result<Value> {
    db_call_with_session_check(db, method, p, &|_| Err(anyhow!("no managed session file")))
}

#[cfg(test)]
pub(crate) fn db_call_with_session_check(
    db: &mut Connection,
    method: &str,
    p: &Value,
    check_session: &HistoryCheck<'_>,
) -> Result<Value> {
    store_call(db, method, p, check_session, &Registry::default())
}

pub(crate) fn store_call(
    db: &mut Connection,
    method: &str,
    p: &Value,
    check_session: &HistoryCheck<'_>,
    live: &Registry,
) -> Result<Value> {
    match method {
        "authorized_call" => authorized_call(db, p, check_session, live),
        "start_task" => start_task(db, p),
        "validate_worker" => validate_worker(db, p),
        "task_runtime" => task_runtime(db, p),
        "task_status" => task_status(db, p, live),
        "finish" => finish(db, p),
        "poll" => poll(db, p),
        "ack" => ack(db, p),
        "wait" => wait(db, p, &|id| live.revoke(id)),
        "settled" => settled(db, p, check_session),
        "cancel" => cancel(db, p, &|id| live.revoke(id)),
        "recover" => recover(db),
        _ => Err(anyhow!("unknown method")),
    }
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct TaskSpec {
    identity: String,
    model: String,
    thinking: String,
}

fn selector<'a>(p: &'a Value, name: &str) -> Result<Option<&'a str>> {
    match &p[name] {
        Value::Null => Ok(None),
        Value::String(id) if !id.trim().is_empty() => Ok(Some(id)),
        _ => Err(anyhow!("{name} must be a nonempty string")),
    }
}

fn delegate(tx: &Transaction<'_>, p: &Value, check_session: &HistoryCheck<'_>) -> Result<Value> {
    let req = p["request_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("request_id required"))?;
    let prompt = p["prompt"]
        .as_str()
        .ok_or_else(|| anyhow!("prompt required"))?;
    let spec: TaskSpec = serde_json::from_value(p["spec"].clone())?;
    ensure!(
        [&spec.identity, &spec.model, &spec.thinking]
            .into_iter()
            .all(|s| !s.trim().is_empty()),
        "spec requires nonempty identity, model and thinking"
    );
    let source = selector(p, "task_id")?;
    let session = selector(p, "session_id")?;
    ensure!(
        session.is_none() || source.is_none(),
        "choose only one session_id or task_id"
    );
    let mode = if session.is_some() {
        "session"
    } else if source.is_some() {
        "task"
    } else {
        "first"
    };
    let owner_worker = p["worker_id"].as_str();
    // The database belongs to one daemon scope. A mapped task with NULL owner is a root.
    let (owner_session, anchor, anchors) = if let Some(worker) = owner_worker {
        let key: Option<String> =
            tx.query_row("SELECT session_key FROM tasks WHERE id=?", [worker], |r| {
                r.get(0)
            })?;
        (
            Some(key.ok_or_else(|| anyhow!("worker has no session mapping"))?),
            None,
            None,
        )
    } else {
        let anchor = p["anchor"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("frontend delegate requires an anchor"))?;
        let anchors = p["anchors"]
            .as_array()
            .filter(|a| a.iter().all(Value::is_string))
            .ok_or_else(|| anyhow!("frontend delegate requires an array of anchors"))?;
        (None, Some(anchor), Some(anchors))
    };
    let existing = tx.query_row(
        "SELECT id,session_key,owner_worker_id,spec,resumed_from,anchor,delegate_selector,prompt FROM tasks WHERE request_id=?",
        [req],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, Option<String>>(2)?, r.get::<_, Option<String>>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, Option<String>>(5)?, r.get::<_, Option<String>>(6)?, r.get::<_, String>(7)?)),
    )
        .optional()?;
    if let Some((id, key, owner, saved_spec, predecessor, saved_anchor, saved_mode, saved_prompt)) =
        existing
    {
        ensure!(
            owner.as_deref() == owner_worker,
            "request_id belongs to another owner"
        );
        if let Some(anchors) = anchors {
            ensure!(
                saved_anchor
                    .as_ref()
                    .is_some_and(|a| anchors.iter().any(|v| v == a)),
                "request_id is not visible on this branch"
            );
        }
        ensure!(key.is_some(), "request_id has no session mapping");
        ensure!(
            saved_mode
                .as_deref()
                .map_or(session.is_none(), |m| m == mode && saved_prompt == prompt)
                && (if session.is_some() {
                    key.as_deref() == session
                } else {
                    predecessor.as_deref() == source
                })
                && saved_anchor.as_deref() == anchor
                && saved_spec
                    .as_deref()
                    .map(serde_json::from_str::<TaskSpec>)
                    .transpose()?
                    .as_ref()
                    == Some(&spec),
            "request_id is already bound to another delegation"
        );
        return Ok(json!({"task_id":id,"session_id":key,"request_id":req,"created":false}));
    }
    let id = hex::encode(Sha256::digest(req.as_bytes()));
    let (key, fingerprint, predecessor) = if source.is_some() || session.is_some() {
        // Select the requested legacy task or the *global* session head. Only
        // return its state if the authenticated owner and branch can see it.
        let not_visible = match (session, owner_worker) {
            (Some(_), _) => "session not visible",
            (None, None) => "source task is not visible on this branch",
            (None, Some(_)) => "source task is not visible to this owner",
        };
        let (source, key, saved_spec, status, witness): (String, Option<String>, Option<String>, String, Option<String>) = tx.query_row(
            "SELECT id,session_key,spec,status,completion_sha256 FROM tasks
             WHERE id=COALESCE(?1,(SELECT id FROM tasks WHERE session_key=?2 ORDER BY rowid DESC LIMIT 1))
             AND owner_session_key IS ?3 AND (?3 IS NOT NULL OR
               (owner_worker_id IS NULL AND anchor IN (SELECT value FROM json_each(?4))))",
            params![source, session, owner_session, serde_json::to_string(&anchors)?],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        ).optional()?.ok_or_else(|| anyhow!(not_visible))?;
        let key = key.ok_or_else(|| anyhow!("source task has no session mapping"))?;
        ensure!(
            status == "completed",
            "source task is not completed: {status}"
        );
        let head: String = tx.query_row(
            "SELECT id FROM tasks WHERE session_key=? ORDER BY rowid DESC LIMIT 1",
            [&key],
            |r| r.get(0),
        )?;
        ensure!(head == source, "source task is not the session head");
        let saved: TaskSpec = serde_json::from_str(
            &saved_spec.ok_or_else(|| anyhow!("source task has no recorded spec"))?,
        )?;
        ensure!(
            saved.identity == spec.identity,
            "source task has a different identity"
        );
        ensure!(!session_busy(tx, &key)?, "session has an active task");
        let fingerprint = continuation_fingerprint(&key, witness.as_deref(), check_session)?;
        (key, Some(fingerprint), Some(source))
    } else {
        (id.clone(), None, None)
    };
    tx.execute(
        "INSERT INTO tasks(id,request_id,prompt,status,anchor,owner_worker_id,session_key,owner_session_key,spec,resumed_from,session_file,delegate_selector) VALUES(?,?,?,'queued',?,?,?,?,?,?,?,?)",
        params![id, req, prompt, anchor, owner_worker, key, owner_session, serde_json::to_string(&spec)?, predecessor, fingerprint, mode],
    )?;
    Ok(json!({"task_id":id,"session_id":key,"request_id":req,"created":true}))
}

fn authorize(db: &Connection, peer: &str, method: &str, p: &Value) -> Result<bool> {
    if peer == "frontend" {
        return Ok(match method {
            "delegate" | "task_status" | "session_status" | "poll" => true,
            "cancel" => return root_task(db, p["task_id"].as_str().unwrap_or_default()),
            "ack" => return root_event(db, p["event_id"].as_i64().unwrap_or(-1)),
            _ => false,
        });
    }
    if peer != "worker" {
        return Ok(false);
    }
    let id = p["worker_id"]
        .as_str()
        .ok_or_else(|| anyhow!("worker_id required"))?;
    let generation = p["generation"]
        .as_i64()
        .ok_or_else(|| anyhow!("generation required"))?;
    if !is_worker_active(db, id, generation)? {
        return Ok(false);
    }
    let valid = match method {
        "delegate" | "session_status" => true,
        "wait" => {
            if let Some(req) = p["request_id"].as_str() {
                db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM tasks WHERE request_id=? AND owner_worker_id=?)",
                    params![req, id],
                    |r| r.get(0),
                )?
            } else if let Some(task) = p["task_id"].as_str() {
                owns_task(db, id, task)?
            } else {
                true
            }
        }
        "task_status" => p["task_id"]
            .as_str()
            .map(|task| owns_task(db, id, task))
            .transpose()?
            .unwrap_or(true),
        "cancel" => owns_task(db, id, p["task_id"].as_str().unwrap_or_default())?,
        "ack" => db.query_row(
            "SELECT EXISTS(SELECT 1 FROM events e JOIN tasks t ON t.id=e.task_id WHERE e.id=?1 AND e.claimed_by=?2 AND t.owner_worker_id=?2)",
            params![p["event_id"].as_i64().unwrap_or(-1), id],
            |r| r.get(0),
        )?,
        _ => false,
    };
    Ok(valid)
}

fn authorized_call(
    db: &mut Connection,
    p: &Value,
    check_session: &HistoryCheck<'_>,
    live: &Registry,
) -> Result<Value> {
    let method = p["method"]
        .as_str()
        .ok_or_else(|| anyhow!("method required"))?;
    let peer = p["kind"]
        .as_str()
        .ok_or_else(|| anyhow!("connection kind required"))?;
    let mut params = match &p["params"] {
        Value::Null => json!({}),
        params if params.is_object() => params.clone(),
        _ => return Err(anyhow!("params must be an object")),
    };
    // The envelope is supplied by the authenticated connection, never by RPC params.
    for key in ["worker_id", "generation"] {
        params[key] = if peer == "worker" {
            p[key].clone()
        } else {
            Value::Null
        };
    }
    // Only the in-process supervisor can signal either phase of process exit.
    params.as_object_mut().unwrap().remove("exited");
    if peer == "frontend" && method == "task_status" && !params["anchors"].is_array() {
        params["anchors"] = json!([]);
    }
    if method == "send" {
        return crate::live::authorize_send(db, peer, &params, live);
    }
    if matches!(method, "steer" | "follow_up") {
        let id = params["task_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("task_id required"))?;
        ensure!(
            params["message"]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty()),
            "message required"
        );
        let (owner, anchor, status, generation): (Option<String>, Option<String>, String, i64) = db
            .query_row(
                "SELECT owner_worker_id,anchor,status,generation FROM tasks WHERE id=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?
            .ok_or_else(|| anyhow!("target task not found"))?;
        match peer {
            "frontend" => {
                ensure!(owner.is_none(), "target belongs to another owner");
                let visible = params["anchors"].as_array().is_some_and(|anchors| {
                    anchors.iter().all(Value::is_string)
                        && anchor
                            .as_ref()
                            .is_some_and(|a| anchors.iter().any(|v| v == a))
                });
                ensure!(visible, "task is not on this branch");
            }
            "worker" => {
                ensure!(
                    owner.as_deref() == params["worker_id"].as_str()
                        && is_worker_active(
                            db,
                            params["worker_id"].as_str().unwrap_or_default(),
                            params["generation"].as_i64().unwrap_or(-1)
                        )?,
                    "method not authorized for this connection or generation"
                );
            }
            _ => return Err(anyhow!("unknown connection kind")),
        }
        ensure!(status == "running", "target task is {status}, not running");
        if let Some(expected) = params.get("target_generation") {
            ensure!(
                expected.as_i64() == Some(generation),
                "stale target generation"
            );
        }
        return Ok(json!({"generation":generation}));
    }
    if method == "delegate" {
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(
            authorize(&tx, peer, method, &params)?,
            "delegate not authorized for this connection or generation"
        );
        let result = delegate(&tx, &params, check_session)?;
        tx.commit()?;
        return Ok(result);
    }
    if method == "session_status" {
        let tx = db.transaction()?;
        ensure!(
            authorize(&tx, peer, method, &params)?,
            "session_status not authorized for this connection or generation"
        );
        let result = session_status(&tx, &params, check_session)?;
        tx.commit()?;
        return Ok(result);
    }
    if !authorize(db, peer, method, &params)? {
        return Err(anyhow!(
            "method not authorized for this connection or generation"
        ));
    }
    if method == "poll" {
        params["roots_only"] = json!(true);
    }
    store_call(db, method, &params, check_session, live)
}

fn start_task(db: &mut Connection, p: &Value) -> Result<Value> {
    let id = p["task_id"]
        .as_str()
        .ok_or_else(|| anyhow!("task_id required"))?;
    let tx = db.transaction()?;
    let row = tx
        .query_row(
            "SELECT prompt,status,session_key,spec,resumed_from,session_file FROM tasks WHERE id=?",
            [id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<String>>(5)?,
                ))
            },
        )
        .optional()?;
    let Some((prompt, status, key, spec, predecessor, session_file)) = row else {
        return Err(anyhow!("task not found"));
    };
    if status != "queued" {
        return Ok(json!({"started":false}));
    }
    let key = key.ok_or_else(|| anyhow!("task has no session mapping"))?;
    let spec: TaskSpec =
        serde_json::from_str(&spec.ok_or_else(|| anyhow!("task has no recorded spec"))?)?;
    let resume = predecessor.is_some();
    ensure!(
        !resume || session_file.is_some(),
        "continuation has no verified session file"
    );
    tx.execute(
        "UPDATE tasks SET status='running',generation=generation+1 WHERE id=? AND status='queued'",
        [id],
    )?;
    let generation: i64 = tx.query_row("SELECT generation FROM tasks WHERE id=?", [id], |r| {
        r.get(0)
    })?;
    tx.commit()?;
    Ok(
        json!({"started":true,"task_id":id,"prompt":prompt,"generation":generation,"session_key":key,"resume":resume,"spec":spec,"session_file":session_file}),
    )
}

fn validate_worker(db: &Connection, p: &Value) -> Result<Value> {
    let id = p["worker_id"]
        .as_str()
        .ok_or_else(|| anyhow!("worker_id required"))?;
    let generation = p["generation"]
        .as_i64()
        .ok_or_else(|| anyhow!("generation required"))?;
    Ok(json!({"valid":is_worker_active(db, id, generation)?}))
}

fn task_runtime(db: &Connection, p: &Value) -> Result<Value> {
    let id = p["task_id"]
        .as_str()
        .ok_or_else(|| anyhow!("task_id required"))?;
    let row: Option<(String, Option<String>, i64)> = db
        .query_row(
            "SELECT status,wait_request_id,generation FROM tasks WHERE id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((status, wait_request_id, generation)) = row else {
        return Err(anyhow!("task not found"));
    };
    Ok(json!({"status":status,"wait_request_id":wait_request_id,"generation":generation}))
}

fn session_busy(db: &Connection, key: &str) -> rusqlite::Result<bool> {
    db.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE session_key=? AND status IN ('queued','running','waiting'))", [key], |r| r.get(0))
}

fn continuation_fingerprint(
    key: &str,
    witness: Option<&str>,
    read: &HistoryCheck<'_>,
) -> Result<String> {
    let (_, actual) = read(key)?;
    ensure!(
        witness == Some("legacy") || witness == Some(actual.as_str()),
        "session history does not match verified completion"
    );
    Ok(actual)
}

fn session_status(db: &Connection, p: &Value, check_session: &HistoryCheck<'_>) -> Result<Value> {
    ensure!(
        p.get("task_id").is_none(),
        "session_status takes session_id, not task_id"
    );
    let requested = selector(p, "session_id")?;
    let (filter, arg) = if let Some(worker) = p["worker_id"].as_str() {
        (
            "owner_session_key=(SELECT session_key FROM tasks WHERE id=?1)",
            worker.to_owned(),
        )
    } else {
        let anchors = match &p["anchors"] {
            Value::Null => "[]".to_owned(),
            Value::Array(a) if a.iter().all(Value::is_string) => serde_json::to_string(a)?,
            _ => return Err(anyhow!("anchors must be an array of strings")),
        };
        ("owner_session_key IS NULL AND owner_worker_id IS NULL AND anchor IN (SELECT value FROM json_each(?1))", anchors)
    };
    // Choose the newest *visible* record, not the global head's fields. A hidden
    // successor affects resumability only, including when it is currently active.
    let mut stmt = db.prepare(&format!(
        "SELECT t.session_key,t.id,t.spec,t.status,
        NOT EXISTS(SELECT 1 FROM tasks h WHERE h.session_key=t.session_key AND h.rowid>t.rowid), t.completion_sha256
        FROM tasks t JOIN (SELECT MAX(rowid) AS visible FROM tasks WHERE {filter}
        AND session_key IS NOT NULL AND (?2 IS NULL OR session_key=?2) GROUP BY session_key) v
        ON t.rowid=v.visible ORDER BY t.rowid"
    ))?;
    let mut rows = stmt.query(params![arg, requested])?;
    let mut sessions = Vec::new();
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        let id: String = row.get(1)?;
        let identity = row
            .get::<_, Option<String>>(2)?
            .and_then(|s| serde_json::from_str::<TaskSpec>(&s).ok())
            .map(|s| s.identity)
            .filter(|s| !s.trim().is_empty());
        let Some(identity) = identity else {
            continue;
        };
        let status: String = row.get(3)?;
        let head: bool = row.get(4)?;
        let active = matches!(status.as_str(), "queued" | "running" | "waiting");
        let can_resume = head
            && status == "completed"
            && !session_busy(db, &key)?
            && continuation_fingerprint(
                &key,
                row.get::<_, Option<String>>(5)?.as_deref(),
                check_session,
            )
            .is_ok();
        sessions.push(json!({"session_id":key,"identity":identity,"last_task_id":id,"active_task_id":active.then_some(&id),"status":status,"can_resume":can_resume}));
    }
    if requested.is_some() {
        sessions.pop().ok_or_else(|| anyhow!("session not visible"))
    } else {
        Ok(json!({"sessions":sessions}))
    }
}

struct StatusRow {
    id: String,
    status: String,
    generation: i64,
}

fn task_status(db: &Connection, p: &Value, live: &Registry) -> Result<Value> {
    if p.get("include_result").is_some() {
        return Err(anyhow!("task_status does not support include_result"));
    }
    let tx = db.unchecked_transaction()?;
    let worker = p["worker_id"].as_str();
    let anchors_value = p
        .get("anchors")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let anchors = serde_json::to_string(&anchors_value)?;
    let (filter, arg) = if let Some(worker) = worker {
        ("owner_worker_id=?", worker)
    } else if let Some(id) = p["task_id"].as_str().filter(|_| p.get("anchors").is_none()) {
        ("id=?", id)
    } else {
        (
            "owner_worker_id IS NULL AND anchor IN (SELECT value FROM json_each(?))",
            anchors.as_str(),
        )
    };
    let mut stmt = tx.prepare(&format!(
        "SELECT id,status,generation FROM tasks WHERE {filter} ORDER BY rowid"
    ))?;
    let rows = stmt
        .query_map([arg], |r| {
            Ok(StatusRow {
                id: r.get(0)?,
                status: r.get(1)?,
                generation: r.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);
    let requested = p["task_id"].as_str();
    let mut tasks = Vec::new();
    for StatusRow {
        id,
        status,
        generation,
    } in rows
    {
        if requested.is_some_and(|wanted| wanted != id) {
            continue;
        }
        let accepting = status == "running" && live.receiving(&id, generation);
        let mut task = json!({"task_id":id,"status":status,"accepting_messages":accepting});
        let unawaited = unawaited_children(&tx, &id)?;
        if !unawaited.is_empty() {
            task["unawaited"] = json!(unawaited);
        }
        if status == "needs_review" {
            // The journal's result can contain arbitrary text, including nested child results.
            // Summarize current unacknowledged events directly, not the historical result snapshot.
            let mut events_stmt = tx.prepare(
                "SELECT e.id,e.status FROM events e
             WHERE e.acked=0 AND (e.task_id=?1 OR e.claimed_by=?1 OR EXISTS(
                 SELECT 1 FROM tasks t WHERE t.id=e.task_id AND t.owner_worker_id=?1
             )) ORDER BY e.id LIMIT 17",
            )?;
            let mut events = events_stmt
                .query_map([id], |r| {
                    Ok(json!({
                        "event_id":r.get::<_,i64>(0)?,"status":r.get::<_,String>(1)?,
                        "acked":false,
                    }))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut diagnostic =
                json!({"reason":"Task needs review; see the terminal event for details"});
            if events.len() > 16 {
                events.truncate(16);
                diagnostic["more_unacknowledged_events"] = json!(true);
            }
            if !events.is_empty() {
                diagnostic["unacknowledged_events"] = json!(events);
            }
            task["diagnostic"] = diagnostic;
        }
        tasks.push(task);
    }
    let result = if requested.is_some() {
        tasks
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("task not visible"))?
    } else {
        let running_count = tasks
            .iter()
            .filter(|t| {
                matches!(
                    t["status"].as_str(),
                    Some("queued" | "running" | "waiting" | "waiting_child" | "resuming")
                )
            })
            .count();
        let pending_events: i64 = if let Some(worker) = worker {
            tx.query_row("SELECT count(*) FROM events e JOIN tasks t ON t.id=e.task_id WHERE t.owner_worker_id=? AND e.acked=0", [worker], |r| r.get(0))?
        } else {
            tx.query_row("SELECT count(*) FROM events e JOIN tasks t ON t.id=e.task_id WHERE t.owner_worker_id IS NULL AND e.acked=0 AND e.anchor IN (SELECT value FROM json_each(?))", [anchors], |r| r.get(0))?
        };
        json!({"running_count":running_count,"pending_events":pending_events,"tasks":tasks})
    };
    tx.commit()?;
    Ok(result)
}

fn finish(db: &mut Connection, p: &Value) -> Result<Value> {
    let id = p["task_id"]
        .as_str()
        .ok_or_else(|| anyhow!("task_id required"))?;
    let status = p["status"].as_str().unwrap_or("needs_review");
    ensure!(
        matches!(status, "completed" | "needs_review"),
        "invalid terminal status"
    );
    require_exit(status, p)?;
    let result = p.get("result").cloned().unwrap_or(Value::Null);
    let text = serde_json::to_string(&result)?;
    let tx = db.transaction()?;
    let generation = p["generation"]
        .as_i64()
        .ok_or_else(|| anyhow!("generation required"))?;
    let changed = tx.execute(
        "UPDATE tasks SET status=?,result=?,wait_request_id=NULL WHERE id=? AND generation=? AND status IN ('running','waiting')",
        params![status, text, id, generation],
    )?;
    if changed == 0 {
        return Ok(json!({"stale":true}));
    }
    append_terminal_event(&tx, id)?;
    let request_id = request_id_for_task(&tx, id)?;
    let resume = resume_settled_parent(&tx, id, &request_id)?;
    tx.commit()?;
    Ok(json!({"action":"finish","worker_id":id,"resume":resume}))
}

fn poll(db: &Connection, p: &Value) -> Result<Value> {
    let anchor = p["anchor"].as_i64().unwrap_or(0);
    let row = db.query_row(
        "SELECT e.id,e.task_id,e.status,e.result,e.anchor FROM events e WHERE e.id>?1 AND e.acked=0 AND
         (NOT ?2 OR EXISTS(SELECT 1 FROM tasks t WHERE t.id=e.task_id AND t.owner_worker_id IS NULL)) ORDER BY e.id LIMIT 1",
        params![anchor, p["roots_only"] == true], EventRow::read,
    ).optional()?;
    Ok(row.map_or_else(|| json!({"empty":true}), EventRow::into_response))
}

fn ack(db: &Connection, p: &Value) -> Result<Value> {
    db.execute(
        "UPDATE events SET acked=1 WHERE id=?",
        [p["event_id"].as_i64().unwrap_or(-1)],
    )?;
    Ok(json!({"ok":true}))
}

fn wait(db: &mut Connection, p: &Value, revoke: &dyn Fn(&str)) -> Result<Value> {
    let tx = db.transaction()?;
    let req_owned;
    let req = if let Some(req) = p["request_id"].as_str() {
        req
    } else if let Some(task) = p["task_id"].as_str() {
        req_owned = request_id_for_task(&tx, task)?;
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
    let row = tx.query_row(
        "SELECT e.id,e.task_id,e.status,e.result,e.anchor,e.claimed_by FROM events e JOIN tasks t ON t.id=e.task_id WHERE t.request_id=? ORDER BY e.id DESC LIMIT 1",
        [req],
        |r| Ok((EventRow::read(r)?, r.get::<_, Option<String>>(5)?)),
    ).ok();
    if let Some((event, claimed_by)) = row {
        if let Some(worker) = p["worker_id"].as_str() {
            if claimed_by.as_deref().is_some_and(|claim| claim != worker) {
                tx.commit()?;
                return Ok(json!({"empty":true}));
            }
            tx.execute(
                "UPDATE events SET claimed_by=? WHERE id=? AND claimed_by IS NULL",
                params![worker, event.id],
            )?;
        }
        tx.commit()?;
        return Ok(event.into_response());
    }
    if let (Some(worker), Some(generation)) = (p["worker_id"].as_str(), p["generation"].as_i64()) {
        if !is_worker_active(&tx, worker, generation)? {
            return Err(anyhow!("stale worker"));
        }
        let child:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE request_id=? AND status IN ('queued','running','waiting'))",[req],|r|r.get(0))?;
        if !child {
            return Ok(json!({"empty":true}));
        }
        revoke(worker);
        tx.execute("UPDATE tasks SET status='waiting',wait_request_id=?,settled=0 WHERE id=? AND generation=?",params![req,worker,generation])?;
    }
    tx.commit()?;
    Ok(json!({"waiting":true,"terminate":true}))
}

fn settled(db: &mut Connection, p: &Value, read: &HistoryCheck<'_>) -> Result<Value> {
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
    let row: Option<(String, Option<String>, String)> = tx
        .query_row(
            "SELECT status,wait_request_id,request_id FROM tasks WHERE id=? AND generation=?",
            params![id, generation],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .ok();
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
            if claimed > 0 {
                tx.execute("UPDATE tasks SET status='running',wait_request_id=NULL,settled=0 WHERE id=? AND generation=?",params![id,generation])?;
                tx.commit()?;
                return Ok(json!({"action":"resume","worker_id":id,"resume":[id]}));
            }
        }
        tx.commit()?;
        return Ok(json!({"action":"wait","worker_id":id,"resume":[]}));
    }
    if p["exited"] == false {
        // The child may have cleared the wait since the supervisor read task_runtime.
        return Ok(json!({"action":"exit","worker_id":id,"resume":[]}));
    }
    ensure!(p["exited"] == true, "completion requires worker exit");
    let unawaited = unawaited_children(&tx, id)?;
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
    // The successful worker has exited. Bind this exact file (including its
    // header) to the native session seen by the verified probe. No valid file
    // means no continuation, not loss of the worker's observed terminal answer.
    let mut witness = None;
    if final_status == "completed" {
        let key: Option<String> =
            tx.query_row("SELECT session_key FROM tasks WHERE id=?", [id], |r| {
                r.get(0)
            })?;
        if let (Some(key), Some(native)) = (key, p["verified_native_id"].as_str()) {
            witness = read(&key)
                .ok()
                .filter(|(header, _)| header == native)
                .map(|(_, sha)| sha);
        }
    }
    let changed=tx.execute("UPDATE tasks SET status=?,result=?,settled=1,completion_sha256=? WHERE id=? AND generation=? AND status='running'",params![final_status,serde_json::to_string(&final_result)?,witness,id,generation])?;
    if changed == 0 {
        return Ok(json!({"action":"stale","worker_id":id,"resume":[]}));
    }
    append_terminal_event(&tx, id)?;
    let resume = resume_settled_parent(&tx, id, &request_id)?;
    tx.commit()?;
    Ok(json!({"action":"finish","worker_id":id,"resume":resume}))
}

fn cancel(db: &mut Connection, p: &Value, revoke: &dyn Fn(&str)) -> Result<Value> {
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
    revoke(id);
    let result = json!({"error":"cancelled by caller"});
    tx.execute("UPDATE tasks SET status='needs_review',result=?,generation=generation+1,wait_request_id=NULL WHERE id=?",params![serde_json::to_string(&result)?,id])?;
    append_terminal_event(&tx, id)?;
    let request_id = request_id_for_task(&tx, id)?;
    let resume = resume_settled_parent(&tx, id, &request_id)?;
    tx.commit()?;
    Ok(
        json!({"action":"cancel","cancelled":true,"worker_id":id,"generation":generation,"resume":resume}),
    )
}

fn recover(db: &mut Connection) -> Result<Value> {
    let tx = db.transaction()?;
    let active: Vec<(String, String, String, Option<String>, i64)> = {
        let mut stmt = tx.prepare("SELECT id,request_id,status,wait_request_id,generation FROM tasks WHERE status IN ('queued','running','waiting') ORDER BY rowid")?;
        let rows = stmt
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .map(Result::unwrap)
            .collect();
        rows
    };
    for (id, _request_id, old_status, wait_request_id, old_generation) in active {
        let child_events = recovery_events(&tx, &id, wait_request_id.as_deref().unwrap_or(""))?;
        let result = json!({"reason":"daemon restarted while task outcome was uncertain; no prompt was replayed","recovered_status":old_status,"previous_generation":old_generation,"wait_request_id":wait_request_id,"unacknowledged_events":child_events});
        tx.execute("UPDATE tasks SET status='needs_review',result=?,generation=generation+1,wait_request_id=NULL,settled=0 WHERE id=?",params![serde_json::to_string(&result)?,id])?;
        append_terminal_event(&tx, &id)?;
    }
    tx.commit()?;
    Ok(json!({"recovered":true}))
}

fn is_worker_active(db: &Connection, id: &str, generation: i64) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND generation=? AND status IN ('running','waiting'))",
        params![id, generation],
        |r| r.get(0),
    )
}

fn require_exit(status: &str, p: &Value) -> Result<()> {
    // `exited` is supplied only by the supervisor after reaping the successful child.
    ensure!(
        status != "completed" || p["exited"] == true,
        "completion requires worker exit"
    );
    Ok(())
}

fn root_task(db: &Connection, task: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND owner_worker_id IS NULL)",
        [task],
        |r| r.get(0),
    )?)
}

fn root_event(db: &Connection, event: i64) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM events e JOIN tasks t ON t.id=e.task_id WHERE e.id=? AND t.owner_worker_id IS NULL)",
        [event], |r| r.get(0),
    )?)
}

fn owns_task(db: &Connection, owner: &str, task: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND owner_worker_id=?)",
        params![task, owner],
        |r| r.get(0),
    )
}

fn request_id_for_task(db: &Connection, task: &str) -> rusqlite::Result<String> {
    db.query_row("SELECT request_id FROM tasks WHERE id=?", [task], |r| {
        r.get(0)
    })
}

fn unawaited_children(db: &Connection, owner: &str) -> rusqlite::Result<Vec<Value>> {
    let mut stmt = db.prepare("SELECT id,status FROM tasks WHERE owner_worker_id=? AND status IN ('queued','running','waiting') ORDER BY rowid")?;
    let rows = stmt
        .query_map([owner], |r| {
            Ok(json!({"task_id":r.get::<_,String>(0)?,"status":r.get::<_,String>(1)?}))
        })?
        .map(Result::unwrap)
        .collect();
    Ok(rows)
}

fn append_terminal_event(tx: &Transaction<'_>, id: &str) -> rusqlite::Result<()> {
    tx.execute("INSERT INTO events(task_id,status,result,anchor) SELECT id,status,result,anchor FROM tasks WHERE id=?",[id])?;
    Ok(())
}

fn claim_event_for_waiting_parent(
    tx: &Transaction<'_>,
    id: &str,
    request_id: &str,
) -> rusqlite::Result<Option<String>> {
    let candidate: Option<String> = tx.query_row(
        "SELECT id FROM tasks WHERE id=(SELECT owner_worker_id FROM tasks WHERE id=?1) AND status='waiting' AND settled=1 AND wait_request_id=?2",
        params![id, request_id],
        |r| r.get(0),
    ).ok();
    let Some(parent) = candidate else {
        return Ok(None);
    };
    let claimed = tx.execute(
        "UPDATE events SET claimed_by=? WHERE task_id=? AND claimed_by IS NULL",
        params![parent, id],
    )?;
    Ok((claimed == 1).then_some(parent))
}

fn resume_settled_parent(
    tx: &Transaction<'_>,
    id: &str,
    request_id: &str,
) -> rusqlite::Result<Vec<String>> {
    let Some(parent) = claim_event_for_waiting_parent(tx, id, request_id)? else {
        return Ok(vec![]);
    };
    tx.execute("UPDATE tasks SET status='running',wait_request_id=NULL,settled=0 WHERE id=? AND status='waiting' AND settled=1",[&parent])?;
    Ok(vec![parent])
}

struct EventRow {
    id: i64,
    task_id: String,
    status: String,
    result: String,
    anchor: Option<String>,
}

impl EventRow {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            task_id: row.get(1)?,
            status: row.get(2)?,
            result: row.get(3)?,
            anchor: row.get(4)?,
        })
    }

    fn into_response(self) -> Value {
        json!({"event":{
            "event_id":self.id,"task_id":self.task_id,"status":self.status,
            "result":decode_result(&self.result),"anchor":self.anchor,
        }})
    }
}

fn recovery_events(db: &Connection, id: &str, waiting: &str) -> rusqlite::Result<Vec<Value>> {
    let mut stmt = db.prepare("SELECT e.id,e.task_id,e.status,e.acked,e.claimed_by,e.result FROM events e JOIN tasks t ON t.id=e.task_id WHERE (e.claimed_by=? OR (?<>'' AND t.request_id=?)) AND e.acked=0 ORDER BY e.id")?;
    let rows = stmt
        .query_map(params![id, waiting, waiting], |r| {
            Ok(json!({
                "event_id":r.get::<_,i64>(0)?,"task_id":r.get::<_,String>(1)?,
                "status":r.get::<_,String>(2)?,"acked":r.get::<_,i64>(3)?!=0,
                "claimed_by":r.get::<_,Option<String>>(4)?,"result":decode_result(&r.get::<_,String>(5)?),
            }))
        })?
        .map(Result::unwrap)
        .collect();
    Ok(rows)
}

fn decode_result(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or(Value::Null)
}
