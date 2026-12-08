use anyhow::{anyhow, Result};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub(crate) fn db_call(db: &mut Connection, method: &str, p: &Value) -> Result<Value> {
    match method {
        "delegate" => delegate(db, p),
        "authorize" => authorize(db, p),
        "authorized_call" => authorized_call(db, p),
        "start_task" => start_task(db, p),
        "validate_worker" => validate_worker(db, p),
        "task_runtime" => task_runtime(db, p),
        "task_status" => task_status(db, p),
        "finish" => finish(db, p),
        "poll" => poll(db, p),
        "ack" => ack(db, p),
        "wait" => wait(db, p),
        "settled" => settled(db, p),
        "cancel" => cancel(db, p),
        "recover" => recover(db),
        _ => Err(anyhow!("unknown method")),
    }
}

fn delegate(db: &Connection, p: &Value) -> Result<Value> {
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

fn authorize(db: &Connection, p: &Value) -> Result<Value> {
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
    if !is_worker_active(db, id, generation)? {
        return Ok(json!({"valid":false}));
    }
    let valid = match method {
        "delegate" | "settled" => true,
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
            "SELECT EXISTS(SELECT 1 FROM events WHERE id=? AND claimed_by=?)",
            params![p["event_id"].as_i64().unwrap_or(-1), id],
            |r| r.get(0),
        )?,
        _ => false,
    };
    Ok(json!({"valid":valid}))
}

fn authorized_call(db: &mut Connection, p: &Value) -> Result<Value> {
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
    if authorize(db, &auth)?["valid"] != true {
        return Err(anyhow!(
            "method not authorized for this connection role or generation"
        ));
    }
    db_call(db, method, params)
}

fn start_task(db: &mut Connection, p: &Value) -> Result<Value> {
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
    tx.execute(
        "UPDATE tasks SET status='running',generation=generation+1 WHERE id=? AND status='queued'",
        [id],
    )?;
    let generation: i64 = tx.query_row("SELECT generation FROM tasks WHERE id=?", [id], |r| {
        r.get(0)
    })?;
    tx.commit()?;
    Ok(json!({"started":true,"task_id":id,"prompt":prompt,"generation":generation}))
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
        .ok();
    let Some((status, wait_request_id, generation)) = row else {
        return Err(anyhow!("task not found"));
    };
    Ok(json!({"status":status,"wait_request_id":wait_request_id,"generation":generation}))
}

fn task_status(db: &Connection, p: &Value) -> Result<Value> {
    if p.get("include_result").is_some() {
        return Err(anyhow!("task_status does not support include_result"));
    }
    let tx = db.unchecked_transaction()?;
    let worker = p["worker_id"].as_str();
    let mut stmt = if worker.is_some() {
        tx.prepare("SELECT id,status,created_at,wait_request_id FROM tasks WHERE owner_worker_id=? ORDER BY rowid")?
    } else if !p.get("anchors").is_some() && p["task_id"].is_string() {
        tx.prepare(
            "SELECT id,status,created_at,wait_request_id FROM tasks WHERE id=? ORDER BY rowid",
        )?
    } else {
        tx.prepare("SELECT id,status,created_at,wait_request_id FROM tasks WHERE anchor IN (SELECT value FROM json_each(?)) ORDER BY rowid")?
    };
    let anchors_value = p
        .get("anchors")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let anchors = serde_json::to_string(&anchors_value)?;
    let rows = if let Some(worker) = worker {
        stmt.query_map([worker], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    } else if !p.get("anchors").is_some() && p["task_id"].is_string() {
        stmt.query_map([p["task_id"].as_str().unwrap()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    } else {
        stmt.query_map([anchors.clone()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    };
    drop(stmt);
    let requested = p["task_id"].as_str();
    let mut tasks = Vec::new();
    for (id, status, created_at, wait_request_id) in rows {
        if requested.is_some_and(|wanted| wanted != id) {
            continue;
        }
        let active_children: i64 = tx.query_row(
            "SELECT count(*) FROM tasks WHERE owner_worker_id=? AND status IN ('queued','running','waiting','waiting_child','resuming')",
            [&id],
            |r| r.get(0),
        )?;
        let now: i64 = tx.query_row("SELECT unixepoch()", [], |r| r.get(0))?;
        let waiting_on_task_id = waiting_child(&tx, &id, wait_request_id.as_deref())?;
        let mut task = json!({
            "task_id":id,
            "status":status,
            "created_at":created_at,
            "elapsed_secs":now.saturating_sub(created_at).max(0) as u64,
            "active_children":active_children,
            "waiting_on":wait_request_id,
            "waiting_on_task_id":waiting_on_task_id,
        });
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
            tx.query_row("SELECT count(*) FROM events e WHERE e.acked=0 AND e.anchor IN (SELECT value FROM json_each(?))", [anchors], |r| r.get(0))?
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
    let mut stmt = db.prepare("SELECT id,task_id,status,result,anchor FROM events WHERE id>? AND acked=0 ORDER BY id LIMIT 1")?;
    let row = stmt.query_row([anchor], EventRow::read);
    Ok(row
        .map(EventRow::into_response)
        .unwrap_or_else(|_| json!({"empty":true})))
}

fn ack(db: &Connection, p: &Value) -> Result<Value> {
    db.execute(
        "UPDATE events SET acked=1 WHERE id=?",
        [p["event_id"].as_i64().unwrap_or(-1)],
    )?;
    Ok(json!({"ok":true}))
}

fn wait(db: &mut Connection, p: &Value) -> Result<Value> {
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
        tx.execute("UPDATE tasks SET status='waiting',wait_request_id=?,settled=0 WHERE id=? AND generation=?",params![req,worker,generation])?;
    }
    tx.commit()?;
    Ok(json!({"waiting":true,"terminate":true}))
}

fn settled(db: &mut Connection, p: &Value) -> Result<Value> {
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
    let changed=tx.execute("UPDATE tasks SET status=?,result=?,settled=1 WHERE id=? AND generation=? AND status='running'",params![final_status,serde_json::to_string(&final_result)?,id,generation])?;
    if changed == 0 {
        return Ok(json!({"action":"stale","worker_id":id,"resume":[]}));
    }
    append_terminal_event(&tx, id)?;
    let resume = resume_settled_parent(&tx, id, &request_id)?;
    tx.commit()?;
    Ok(json!({"action":"finish","worker_id":id,"resume":resume}))
}

fn cancel(db: &mut Connection, p: &Value) -> Result<Value> {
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
    append_terminal_event(&tx, id)?;
    let request_id = request_id_for_task(&tx, id)?;
    let parent = claim_event_for_waiting_parent(&tx, id, &request_id)?;
    // Cancel keeps its id-only UPDATE; finish/settled recheck waiting and settled.
    if let Some(parent) = &parent {
        tx.execute(
            "UPDATE tasks SET status='running',wait_request_id=NULL,settled=0 WHERE id=?",
            [parent],
        )?;
    }
    let resume: Vec<_> = parent.into_iter().collect();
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

pub(crate) fn waiting_child(
    db: &Connection,
    parent: &str,
    request_id: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    let Some(request_id) = request_id else {
        return Ok(None);
    };
    // Children with their own anchor are routed as roots, not into this parent's history.
    db.query_row(
        "SELECT id FROM tasks WHERE request_id=? AND owner_worker_id=? AND anchor IS NULL",
        params![request_id, parent],
        |r| r.get(0),
    )
    .optional()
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
        "SELECT id FROM tasks WHERE status='waiting' AND settled=1 AND wait_request_id=? ORDER BY rowid LIMIT 1",
        [request_id],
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
