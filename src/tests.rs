use rusqlite::{params, Connection};
use serde_json::{json, Value};

use crate::{
    pi::{pi_result, safe_error},
    store::db_call,
    worker::worker_token,
};

fn db() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,request_id TEXT UNIQUE NOT NULL,prompt TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL DEFAULT 'null',anchor TEXT,generation INTEGER NOT NULL DEFAULT 0,wait_request_id TEXT,settled INTEGER NOT NULL DEFAULT 0,owner_worker_id TEXT,created_at INTEGER NOT NULL DEFAULT (unixepoch())); CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,task_id TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL,anchor TEXT,acked INTEGER NOT NULL DEFAULT 0,claimed_by TEXT);").unwrap();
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
    assert_eq!(first["event"]["result"], "one");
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
    assert_eq!(second["event"]["result"], "two");
}

#[test]
fn recovery_is_durable_across_database_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.sqlite");
    {
        let mut db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,request_id TEXT UNIQUE NOT NULL,prompt TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL DEFAULT 'null',anchor TEXT,generation INTEGER NOT NULL DEFAULT 0,wait_request_id TEXT,settled INTEGER NOT NULL DEFAULT 0,owner_worker_id TEXT,created_at INTEGER NOT NULL DEFAULT (unixepoch())); CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,task_id TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL,anchor TEXT,acked INTEGER NOT NULL DEFAULT 0,claimed_by TEXT);").unwrap();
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
    let event_id = db.last_insert_rowid();
    db.execute("UPDATE tasks SET status='completed' WHERE id='child'", [])
        .unwrap();
    let recovered = call(&mut db, "recover", json!({}));
    assert_eq!(recovered["recovered"], true);
    let parent = call(&mut db, "task_status", json!({"task_id":"parent"}));
    assert_eq!(parent["task_id"], "parent");
    assert_eq!(parent["status"], "needs_review");
    assert_eq!(parent["active_children"], 0);
    assert!(parent["created_at"].as_i64().is_some());
    assert!(parent["elapsed_secs"].as_u64().is_some());
    assert_eq!(parent["waiting_on"], Value::Null);
    assert_eq!(
        parent["diagnostic"],
        json!({
            "reason":"Task needs review; see the terminal event for details",
            "unacknowledged_events":[{"event_id":event_id,"status":"completed","acked":false},{"event_id":2,"status":"needs_review","acked":false}]
        })
    );
    assert_eq!(
        call(&mut db, "task_runtime", json!({"task_id":"parent"}))["generation"],
        2
    );
    let full = call(&mut db, "poll", json!({"anchor":event_id}));
    let recovery = &full["event"]["result"];
    assert_eq!(recovery["previous_generation"], 1);
    assert_eq!(recovery["wait_request_id"], "child-req");
    assert_eq!(recovery["recovered_status"], "waiting");
    assert_eq!(
        recovery["unacknowledged_events"],
        json!([{
            "event_id":event_id,"task_id":"child","status":"completed","acked":false,"claimed_by":"parent","result":"evidence"
        }])
    );
    call(&mut db, "ack", json!({"event_id":event_id}));
    let parent = call(&mut db, "task_status", json!({"task_id":"parent"}));
    assert_eq!(
        parent["diagnostic"]["unacknowledged_events"],
        json!([{
            "event_id":2,"status":"needs_review","acked":false
        }])
    );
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
        ),
        result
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
    assert_eq!(state["task_id"], "parent");
    assert_eq!(state["status"], "completed_with_unawaited");
    assert_eq!(state["active_children"], 1);
    assert!(state["created_at"].as_i64().is_some());
    assert_eq!(
        state["unawaited"],
        json!([{"task_id":"child","status":"queued"}])
    );
    let event = call(&mut db, "poll", json!({}));
    assert_eq!(
        event["event"]["result"],
        json!({
            "assistant_result":"parent done","unawaited":[{"task_id":"child","status":"queued"}]
        })
    );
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

#[test]
fn task_status_needs_only_metadata_and_bounds_unacknowledged_events() {
    let mut db = Connection::open_in_memory().unwrap();
    // Task snapshot metadata is available without loading result/prompt payloads.
    db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,status TEXT,owner_worker_id TEXT,created_at INTEGER,wait_request_id TEXT);
        CREATE TABLE events(id INTEGER PRIMARY KEY,task_id TEXT,status TEXT,acked INTEGER,claimed_by TEXT);
        INSERT INTO tasks VALUES('parent','running',NULL,100,NULL),('child','completed','parent',100,NULL),('other','completed',NULL,100,NULL);
        INSERT INTO events VALUES(1,'child','completed',1,'parent'),(2,'other','completed',0,NULL),
            (3,'child','completed',0,NULL);").unwrap();
    let snapshot = call(&mut db, "task_status", json!({"task_id":"parent"}));
    assert_eq!(snapshot["task_id"], "parent");
    assert_eq!(snapshot["status"], "running");
    assert_eq!(snapshot["active_children"], 0);
    assert_eq!(snapshot["created_at"], 100);
    for value in [json!(true), json!(false), Value::Null] {
        let error = db_call(
            &mut db,
            "task_status",
            &json!({"task_id":"parent","include_result":value}),
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "task_status does not support include_result"
        );
    }
    db.execute_batch(
        "UPDATE tasks SET status='needs_review' WHERE id='parent';
        WITH RECURSIVE ids(n) AS (VALUES(4) UNION ALL SELECT n+1 FROM ids WHERE n<20)
        INSERT INTO events SELECT n,'child','completed',0,'parent' FROM ids;",
    )
    .unwrap();
    let row = call(&mut db, "task_status", json!({"task_id":"parent"}));
    let diagnostic = &row["diagnostic"];
    assert_eq!(diagnostic["more_unacknowledged_events"], true);
    let events = diagnostic["unacknowledged_events"].as_array().unwrap();
    assert_eq!(events.len(), 16);
    for (id, event) in (3..=18).zip(events) {
        assert_eq!(
            event,
            &json!({"event_id":id,"status":"completed","acked":false})
        );
    }
}

#[test]
fn task_status_summary_scopes_frontend_anchors_and_worker_direct_children() {
    let mut db = db();
    add_task(&db, "branch-a", "a", "running", 1, None);
    add_task(&db, "branch-b", "b", "queued", 0, None);
    add_task(&db, "child", "c", "completed", 1, Some("branch-a"));
    add_task(&db, "grandchild", "g", "running", 1, Some("child"));
    db.execute("UPDATE tasks SET anchor='anchor-a' WHERE id='branch-a'", [])
        .unwrap();
    db.execute("UPDATE tasks SET anchor='anchor-b' WHERE id='branch-b'", [])
        .unwrap();
    db.execute("INSERT INTO events(task_id,status,result,anchor,acked) VALUES('branch-a','running','null','anchor-a',0),('branch-b','queued','null','anchor-b',0)", []).unwrap();

    let frontend = call(&mut db, "task_status", json!({"anchors":["anchor-a"]}));
    assert_eq!(frontend["running_count"], 1);
    assert_eq!(frontend["pending_events"], 1);
    assert_eq!(frontend["tasks"][0]["task_id"], "branch-a");
    assert_eq!(frontend["tasks"][0]["active_children"], 0);
    assert!(frontend["tasks"][0]["created_at"].as_i64().is_some());
    let worker = call(&mut db, "task_status", json!({"worker_id":"branch-a"}));
    assert_eq!(worker["running_count"], 0);
    assert_eq!(worker["pending_events"], 0);
    assert_eq!(worker["tasks"][0]["task_id"], "child");
    assert_eq!(worker["tasks"][0]["active_children"], 1);
    assert_eq!(
        worker["tasks"][0]["unawaited"],
        json!([{"task_id":"grandchild","status":"running"}])
    );
    assert!(db_call(
        &mut db,
        "task_status",
        &json!({"task_id":"branch-b","anchors":["anchor-a"]})
    )
    .is_err());
    assert_eq!(
        call(&mut db, "task_status", json!({"worker_id":"child"}))["tasks"][0]["task_id"],
        "grandchild"
    );
    assert!(db_call(
        &mut db,
        "task_status",
        &json!({"worker_id":"branch-a","task_id":"grandchild"})
    )
    .is_err());
}
