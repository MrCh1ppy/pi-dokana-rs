use rusqlite::{params, Connection};
use serde_json::{json, Value};

use crate::{
    db_actor::{init_schema, Db},
    pi::{pi_result, safe_error},
    store::{db_call, db_call_with_session_check},
    worker::worker_token,
};

fn db() -> Connection {
    let mut db = Connection::open_in_memory().unwrap();
    init_schema(&mut db).unwrap();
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
    db.execute("INSERT INTO tasks(id,request_id,prompt,status,generation,owner_worker_id,session_key,owner_session_key,spec) VALUES(?,?,?,?,?,?,?,?,?)",params![id,request,"work",status,generation,owner,id,owner,spec("sample").to_string()]).unwrap();
}
fn call(db: &mut Connection, method: &str, p: Value) -> Value {
    db_call(db, method, &p).unwrap()
}
fn envelope(worker: Option<(&str, i64)>, method: &str, params: Value) -> Value {
    let mut envelope = json!({"kind":"frontend","method":method,"params":params});
    if let Some((id, generation)) = worker {
        envelope["kind"] = json!("worker");
        envelope["worker_id"] = json!(id);
        envelope["generation"] = json!(generation);
    }
    envelope
}
fn rpc(
    db: &mut Connection,
    worker: Option<(&str, i64)>,
    method: &str,
    params: Value,
) -> anyhow::Result<Value> {
    db_call(db, "authorized_call", &envelope(worker, method, params))
}
fn spec(identity: &str) -> Value {
    json!({"identity":identity,"model":"provider/model","thinking":"high"})
}
fn delegation(request: &str, identity: &str) -> Value {
    json!({"request_id":request,"prompt":"work","spec":spec(identity)})
}
fn frontend(request: &str, identity: &str, ancestors: &[&str]) -> Value {
    let mut p = delegation(request, identity);
    p["anchor"] = json!(request);
    p["anchors"] = json!(ancestors);
    p
}
fn continuation(mut p: Value, source: &str) -> Value {
    p["task_id"] = json!(source);
    p
}

fn delegate_checked(
    db: &mut Connection,
    peer: Option<(&str, i64)>,
    p: Value,
) -> anyhow::Result<Value> {
    db_call_with_session_check(
        db,
        "authorized_call",
        &envelope(peer, "delegate", p),
        &fixture_history,
    )
}

fn task_id(reply: &Value) -> &str {
    reply["task_id"].as_str().unwrap()
}

fn start(db: &mut Connection, id: &str) -> Value {
    call(db, "start_task", json!({"task_id":id}))
}

fn fixture_history(_: &str) -> anyhow::Result<(String, String)> {
    Ok(("native".into(), "verified-file".into()))
}
fn settle_after_exit(db: &mut Connection, id: &str, generation: i64) -> Value {
    db_call_with_session_check(
        db,
        "settled",
        &json!({"worker_id":id,"generation":generation,"result":"done","exited":true,"verified_native_id":"native"}),
        &fixture_history,
    ).unwrap()
}
fn started(db: &mut Connection, id: &str, request: &str, owner: Option<&str>) -> i64 {
    add_task(db, id, request, "queued", 0, owner);
    let v = call(db, "start_task", json!({"task_id":id}));
    v["generation"].as_i64().unwrap()
}

#[test]
fn live_input_checks_state_branch_owner_and_generations_without_mutation() {
    let mut db = db();
    add_task(&db, "root", "r", "running", 7, None);
    add_task(&db, "child", "c", "running", 2, Some("root"));
    db.execute("UPDATE tasks SET anchor='a'", []).unwrap();
    let params = json!({"task_id":"root","anchors":["a"],"message":"note"});
    for method in ["steer", "follow_up"] {
        assert_eq!(
            rpc(&mut db, None, method, params.clone()).unwrap()["generation"],
            7
        );
        for (key, value, why) in [
            ("anchors", json!(["b"]), "branch"),
            ("task_id", json!("missing"), "not found"),
            ("task_id", json!("child"), "owner"),
            ("target_generation", json!(6), "stale"),
        ] {
            let mut p = params.clone();
            p[key] = value;
            assert!(rpc(&mut db, None, method, p)
                .unwrap_err()
                .to_string()
                .contains(why));
        }
        let mut child = params.clone();
        child["task_id"] = json!("child");
        assert!(rpc(&mut db, Some(("root", 7)), method, child.clone()).is_ok());
        assert!(rpc(&mut db, Some(("root", 6)), method, child).is_err());
        for status in [
            "queued",
            "waiting",
            "completed",
            "needs_review",
            "completed_with_unawaited",
        ] {
            db.execute("UPDATE tasks SET status=? WHERE id='root'", [status])
                .unwrap();
            assert!(rpc(&mut db, None, method, params.clone())
                .unwrap_err()
                .to_string()
                .contains(status));
        }
        db.execute("UPDATE tasks SET status='running' WHERE id='root'", [])
            .unwrap();
    }
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM events", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn delegate_is_idempotent_and_rejects_cross_worker_request_replay() {
    let mut db = db();
    let parent = started(&mut db, "parent", "p", None);
    let other = started(&mut db, "other", "o", None);
    let params = delegation("stable", "opaque/v1");
    let peer = Some(("parent", parent));
    let first = rpc(&mut db, peer, "delegate", params.clone()).unwrap();
    let mut replay = params.clone();
    replay["prompt"] = json!("different");
    assert!(rpc(&mut db, peer, "delegate", replay.clone()).is_err());
    // A migrated pre-M2 receipt preserves its original prompt-insensitive replay.
    db.execute(
        "UPDATE tasks SET delegate_selector=NULL WHERE request_id='stable'",
        [],
    )
    .unwrap();
    let again = rpc(&mut db, peer, "delegate", replay).unwrap();
    assert_eq!(first["task_id"], again["task_id"]);
    assert_eq!(first["created"], true);
    assert_eq!(again["created"], false);
    assert!(rpc(&mut db, Some(("other", other)), "delegate", params).is_err());
    assert!(rpc(&mut db, peer, "delegate", delegation("stable", "opaque/v2"),).is_err());
    let started = call(&mut db, "start_task", json!({"task_id":first["task_id"]}));
    assert_eq!(started["prompt"], "work");
    assert_eq!(started["spec"], spec("opaque/v1"));
    assert_eq!(started["session_key"], first["task_id"]);
    assert_eq!(started["resume"], false);
    let key = started["session_key"].as_str().unwrap();
    assert_eq!(key.len(), 64);
    assert!(key.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM tasks WHERE owner_worker_id IS NOT NULL",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
}

#[test]
fn delegation_uses_authenticated_peer_at_arbitrary_depth() {
    let mut db = db();
    let mut root_params = frontend("root", "root-identity", &[]);
    root_params["worker_id"] = json!("fake");
    root_params["generation"] = json!(123);
    let root = rpc(&mut db, None, "delegate", root_params).unwrap();
    let parent = task_id(&root);
    let started = call(&mut db, "start_task", json!({"task_id":parent}));
    assert_eq!(started["spec"], spec("root-identity"));
    let pg = started["generation"].as_i64().unwrap();
    let mut missing = frontend("missing", "opaque", &[]);
    missing.as_object_mut().unwrap().remove("spec");
    assert!(rpc(&mut db, None, "delegate", missing).is_err());
    assert!(rpc(&mut db, None, "delegate", delegation("no-anchor", "opaque")).is_err());
    let mut stale = delegation("stale", "opaque");
    stale["generation"] = json!(pg);
    assert!(rpc(&mut db, Some((parent, pg + 1)), "delegate", stale).is_err());
    let unbound = json!({
        "kind":"worker","method":"delegate","params":{"worker_id":parent,"generation":pg},
    });
    assert!(db_call(&mut db, "authorized_call", &unbound).is_err());

    let mut current = (parent.to_string(), pg);
    for depth in 1..=6 {
        let identity = format!("node::{depth}");
        let mut params = delegation(&format!("request-{depth}"), &identity);
        params["worker_id"] = json!("fake");
        params["anchor"] = json!("root");
        let owner = Some((current.0.as_str(), current.1));
        let child = rpc(&mut db, owner, "delegate", params).unwrap();
        let child_id = child["task_id"].as_str().unwrap();
        let started = call(&mut db, "start_task", json!({"task_id":child_id}));
        assert_eq!(started["spec"], spec(&identity));
        let selector = json!({"task_id":child_id});
        assert_eq!(
            rpc(&mut db, owner, "task_status", selector.clone()).unwrap()["task_id"],
            child_id
        );
        assert!(rpc(&mut db, None, "cancel", selector.clone()).is_err());
        if depth > 1 {
            assert!(rpc(&mut db, Some((parent, pg)), "task_status", selector).is_err());
        }
        current = (
            child_id.to_string(),
            started["generation"].as_i64().unwrap(),
        );
    }
    let branch = json!({"anchors":["root"],"worker_id":parent,"generation":pg});
    let view = rpc(&mut db, None, "task_status", branch).unwrap();
    assert_eq!(view["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(view["tasks"][0]["task_id"], parent);
    assert!(rpc(&mut db, None, "task_status", json!({"task_id":parent})).is_err());
}

#[test]
fn frontend_continuation_is_head_and_branch_bound_and_replays_after_head_moves() {
    let mut db = db();
    let first = delegate_checked(&mut db, None, frontend("first", "opaque/v1", &[])).unwrap();
    let id = task_id(&first);
    let next = continuation(frontend("next", "opaque/v1", &["first"]), id);
    for phase in ["queued", "running"] {
        let error = delegate_checked(&mut db, None, next.clone()).unwrap_err();
        assert!(error.to_string().contains(phase));
        if phase == "queued" {
            start(&mut db, id);
        }
    }
    assert!(
        rpc(&mut db, Some((id, 1)), "settled", json!({"exited":true}))
            .unwrap_err()
            .to_string()
            .contains("not authorized")
    );
    assert!(db_call(
        &mut db,
        "finish",
        &json!({"task_id":id,"generation":1,"status":"completed"})
    )
    .is_err());
    assert!(delegate_checked(&mut db, None, next.clone()).is_err());
    settle_after_exit(&mut db, id, 1);

    let sibling = continuation(frontend("next", "opaque/v1", &["next", "other-branch"]), id);
    assert!(delegate_checked(&mut db, None, sibling)
        .unwrap_err()
        .to_string()
        .contains("not visible"));
    let mismatch = continuation(frontend("next", "opaque/v2", &["first"]), id);
    assert!(delegate_checked(&mut db, None, mismatch)
        .unwrap_err()
        .to_string()
        .contains("different identity"));

    let mut next = next;
    next["spec"]["model"] = json!("provider/changed");
    next["spec"]["thinking"] = json!("low");
    let second = delegate_checked(&mut db, None, next.clone()).unwrap();
    let second_id = task_id(&second);
    assert_ne!(second_id, id);
    let new_branch = continuation(frontend("competing", "opaque/v1", &["first"]), id);
    assert!(delegate_checked(&mut db, None, new_branch)
        .unwrap_err()
        .to_string()
        .contains("not the session head"));
    let second_started = start(&mut db, second_id);
    assert_eq!(second_started["session_key"], id);
    assert_eq!(second_started["resume"], true);
    assert_eq!(second_started["spec"], next["spec"]);
    assert_eq!(second_started["session_file"], "verified-file");
    settle_after_exit(&mut db, second_id, 1);
    let hidden = continuation(frontend("third", "opaque/v1", &["first"]), second_id);
    assert!(delegate_checked(&mut db, None, hidden).is_err());
    let third = delegate_checked(
        &mut db,
        None,
        continuation(
            frontend("third", "opaque/v1", &["first", "next"]),
            second_id,
        ),
    )
    .unwrap();
    assert_eq!(start(&mut db, task_id(&third))["session_key"], id);

    // Knowing the request and its creation anchor is not branch attestation.
    assert!(rpc(&mut db, None, "delegate", next.clone())
        .unwrap_err()
        .to_string()
        .contains("not visible"));
    next["anchors"] = json!(["next"]);
    // Neither the predecessor nor the newer head needs to be visible for replay.
    assert_eq!(
        rpc(&mut db, None, "delegate", next.clone()).unwrap(),
        json!({"task_id":second_id,"session_id":id,"request_id":"next","created":false})
    );
    next["task_id"] = json!(task_id(&third));
    assert!(delegate_checked(&mut db, None, next).is_err());
    assert_eq!(
        db.query_row("SELECT count(*) FROM tasks", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        3
    );
}

#[test]
fn hidden_legacy_sources_are_indistinguishable_from_missing_in_every_state() {
    let mut db = db();
    let pg = started(&mut db, "unrelated-parent", "u", None);
    let first = delegate_checked(&mut db, None, frontend("first", "opaque", &["first"])).unwrap();
    let source = task_id(&first);
    for (peer, params) in [
        (None, frontend("try", "opaque", &["elsewhere"])),
        (Some(("unrelated-parent", pg)), delegation("try", "opaque")),
    ] {
        let missing = delegate_checked(&mut db, peer, continuation(params.clone(), "missing"))
            .unwrap_err()
            .to_string();
        for state in [
            "queued",
            "running",
            "waiting",
            "completed",
            "cancelled",
            "needs_review",
        ] {
            db.execute("UPDATE tasks SET status=? WHERE id=?", [state, source])
                .unwrap();
            let error =
                delegate_checked(&mut db, peer, continuation(params.clone(), source)).unwrap_err();
            assert_eq!(error.to_string(), missing);
        }
    }
}

#[test]
fn session_addressing_never_falls_back_or_appends_over_an_active_turn() {
    let mut db = db();
    let first = delegate_checked(&mut db, None, frontend("first", "opaque", &[])).unwrap();
    let key = task_id(&first);
    start(&mut db, key);
    settle_after_exit(&mut db, key, 1);
    let mut p = frontend("next", "opaque", &["first", "next"]);
    p["session_id"] = json!(key);
    let next = delegate_checked(&mut db, None, p.clone()).unwrap();
    p["request_id"] = json!("third");
    let head = task_id(&next);
    for state in ["queued", "running", "waiting", "cancelled", "needs_review"] {
        db.execute("UPDATE tasks SET status=? WHERE id=?", [state, head])
            .unwrap();
        assert!(delegate_checked(&mut db, None, p.clone())
            .unwrap_err()
            .to_string()
            .contains(state));
    }
    db.execute("UPDATE tasks SET status='completed' WHERE id=?", [head])
        .unwrap();
    for state in ["queued", "running", "waiting"] {
        db.execute("UPDATE tasks SET status=? WHERE id=?", [state, key])
            .unwrap();
        assert!(delegate_checked(&mut db, None, p.clone())
            .unwrap_err()
            .to_string()
            .contains("active task"));
    }
    db.execute("UPDATE tasks SET spec=NULL WHERE id=?", [head])
        .unwrap();
    assert!(rpc(
        &mut db,
        None,
        "session_status",
        json!({"session_id":key,"anchors":["first","next"]})
    )
    .is_err());
}

#[test]
fn session_addressing_serializes_competitors_and_replays_without_preflight() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scope.db");
    let mut db = Connection::open(&path).unwrap();
    init_schema(&mut db).unwrap();
    let first = delegate_checked(&mut db, None, frontend("one", "opaque", &[])).unwrap();
    let key = task_id(&first);
    assert_eq!(first["session_id"], key);
    start(&mut db, key);
    settle_after_exit(&mut db, key, 1);
    let visible = json!({"anchors":["one"],"session_id":key});
    let healthy = db_call_with_session_check(
        &mut db,
        "authorized_call",
        &envelope(None, "session_status", visible.clone()),
        &fixture_history,
    )
    .unwrap();
    assert_eq!(
        healthy,
        json!({"session_id":key,"identity":"opaque","last_task_id":key,"active_task_id":null,"status":"completed","can_resume":true})
    );
    assert_eq!(
        rpc(&mut db, None, "session_status", visible.clone()).unwrap()["can_resume"],
        false
    );
    assert_eq!(
        rpc(&mut db, None, "session_status", json!({})).unwrap(),
        json!({"sessions":[]})
    );
    let request = |req| {
        let mut p = frontend(req, "opaque", &["one", req]);
        p["session_id"] = json!(key);
        p
    };
    assert!(rpc(&mut db, None, "delegate", request("no-history")).is_err());
    let mut wrong = request("wrong");
    wrong["spec"]["identity"] = json!("another");
    assert!(delegate_checked(&mut db, None, wrong).is_err());
    assert!(delegate_checked(&mut db, None, continuation(request("conflict"), key)).is_err());
    let barrier = std::sync::Barrier::new(2);
    let (req, second) = std::thread::scope(|scope| {
        let race = |req| {
            let mut conn = Connection::open(&path).unwrap();
            barrier.wait();
            (req, delegate_checked(&mut conn, None, request(req)))
        };
        let a = scope.spawn(move || race("a"));
        let b = race("b");
        let a = a.join().unwrap();
        match (a, b) {
            ((req, Ok(v)), (_, Err(e))) | ((_, Err(e)), (req, Ok(v))) => {
                // The loser cannot observe the winner's branch or status.
                assert_eq!(e.to_string(), "session not visible");
                (req, v)
            }
            other => panic!("expected exactly one winner: {other:?}"),
        }
    });
    assert_eq!(second["session_id"], key);
    let hidden = rpc(&mut db, None, "session_status", visible).unwrap();
    assert_eq!(
        hidden,
        json!({"session_id":key,"identity":"opaque","last_task_id":key,"active_task_id":null,"status":"completed","can_resume":false})
    );
    let current = rpc(&mut db, None, "session_status", json!({"anchors":[req]})).unwrap();
    assert_eq!(current["sessions"][0]["active_task_id"], second["task_id"]);
    assert_eq!(current["sessions"][0]["status"], "queued");
    let mut p = request("third");
    p["anchors"] = json!([req, "third"]);
    assert!(delegate_checked(&mut db, None, p.clone())
        .unwrap_err()
        .to_string()
        .contains("queued"));
    start(&mut db, task_id(&second));
    settle_after_exit(&mut db, task_id(&second), 1);
    delegate_checked(&mut db, None, p).unwrap();
    let mut invisible_replay = request(req);
    invisible_replay["anchors"] = json!(["one"]);
    assert!(rpc(&mut db, None, "delegate", invisible_replay)
        .unwrap_err()
        .to_string()
        .contains("not visible"));
    let replay = rpc(&mut db, None, "delegate", request(req)).unwrap();
    assert_eq!(
        replay,
        json!({"session_id":key,"request_id":req,"task_id":second["task_id"],"created":false})
    );
    let mut switched = request(req);
    switched.as_object_mut().unwrap().remove("session_id");
    assert!(rpc(&mut db, None, "delegate", continuation(switched, key)).is_err());
}

#[test]
fn two_level_continuations_follow_parent_sessions_but_operations_use_the_current_turn() {
    let mut db = db();
    let root = delegate_checked(&mut db, None, frontend("a1", "a", &[])).unwrap();
    let a1 = task_id(&root);
    start(&mut db, a1);
    let a1_peer = Some((a1, 1));
    let child = delegate_checked(&mut db, a1_peer, delegation("b1", "b")).unwrap();
    let b1 = task_id(&child);
    start(&mut db, b1);
    let grandchild = delegate_checked(&mut db, Some((b1, 1)), delegation("c1", "c")).unwrap();
    let c1 = task_id(&grandchild);
    start(&mut db, c1);
    settle_after_exit(&mut db, c1, 1);
    let c1_event = rpc(&mut db, Some((b1, 1)), "wait", json!({"task_id":c1})).unwrap()["event"]
        ["event_id"]
        .clone();
    settle_after_exit(&mut db, b1, 1);
    let b1_event = rpc(&mut db, a1_peer, "wait", json!({"request_id":"b1"})).unwrap()["event"]
        ["event_id"]
        .clone();
    assert_eq!(
        rpc(&mut db, None, "poll", json!({})).unwrap(),
        json!({"empty":true})
    );
    assert!(rpc(&mut db, None, "ack", json!({"event_id":b1_event})).is_err());
    settle_after_exit(&mut db, a1, 1);

    let root = delegate_checked(
        &mut db,
        None,
        continuation(frontend("a2", "a", &["a1"]), a1),
    )
    .unwrap();
    let a2 = task_id(&root);
    assert_eq!(start(&mut db, a2)["session_key"], a1);
    let a2_peer = Some((a2, 1));
    // Sharing the parent's history permits an explicit continuation, not a
    // retry of a request owned by the previous parent process's task.
    assert!(delegate_checked(&mut db, a2_peer, delegation("b1", "b")).is_err());
    assert!(rpc(&mut db, a1_peer, "session_status", json!({})).is_err());
    let visible = rpc(
        &mut db,
        a2_peer,
        "session_status",
        json!({"worker_id":b1,"generation":1}),
    )
    .unwrap();
    assert_eq!(visible["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(visible["sessions"][0]["session_id"], b1);
    assert!(rpc(&mut db, a2_peer, "session_status", json!({"session_id":c1})).is_err());
    let b2_request = continuation(delegation("b2", "b"), b1);
    let other = delegate_checked(&mut db, None, frontend("other", "a", &[])).unwrap();
    let other_id = task_id(&other);
    start(&mut db, other_id);
    assert!(
        delegate_checked(&mut db, Some((other_id, 1)), b2_request.clone())
            .unwrap_err()
            .to_string()
            .contains("not visible to this owner")
    );
    assert!(delegate_checked(
        &mut db,
        None,
        continuation(frontend("front-cannot", "b", &["a1"]), b1)
    )
    .is_err());
    assert!(delegate_checked(&mut db, a1_peer, b2_request.clone()).is_err());
    let child = delegate_checked(&mut db, a2_peer, b2_request).unwrap();
    let b2 = task_id(&child);
    assert_eq!(start(&mut db, b2)["session_key"], b1);
    assert!(rpc(&mut db, a2_peer, "wait", json!({"task_id":b1})).is_err());
    assert!(rpc(&mut db, a2_peer, "wait", json!({"request_id":"b1"})).is_err());
    assert!(rpc(&mut db, a2_peer, "cancel", json!({"task_id":b1})).is_err());
    assert!(rpc(&mut db, a2_peer, "ack", json!({"event_id":b1_event})).is_err());

    let b2_peer = Some((b2, 1));
    assert!(rpc(&mut db, b2_peer, "ack", json!({"event_id":c1_event})).is_err());
    let grandchild =
        delegate_checked(&mut db, b2_peer, continuation(delegation("c2", "c"), c1)).unwrap();
    let c2 = task_id(&grandchild);
    assert_eq!(start(&mut db, c2)["session_key"], c1);
    assert_eq!(
        rpc(&mut db, b2_peer, "wait", json!({"task_id":c2})).unwrap()["waiting"],
        true
    );
    assert_eq!(
        call(
            &mut db,
            "settled",
            json!({"worker_id":b2,"generation":1,"exited":false})
        )["action"],
        "wait"
    );
    assert_eq!(settle_after_exit(&mut db, c2, 1)["resume"], json!([b2]));
    let receipt = rpc(&mut db, b2_peer, "wait", json!({"request_id":"c2"})).unwrap();
    assert_eq!(receipt["event"]["task_id"], c2);
    assert_eq!(
        rpc(
            &mut db,
            b2_peer,
            "ack",
            json!({"event_id":receipt["event"]["event_id"]})
        )
        .unwrap()["ok"],
        true
    );
    assert_eq!(
        rpc(&mut db, a2_peer, "cancel", json!({"task_id":b2})).unwrap()["cancelled"],
        true
    );
}

#[test]
fn waiting_and_unsuccessful_heads_cannot_be_continued() {
    let mut db = db();
    for (request, status) in [
        ("waiting", "waiting"),
        ("cancelled", "needs_review"),
        ("failed", "needs_review"),
        ("unawaited", "completed_with_unawaited"),
    ] {
        let root = delegate_checked(&mut db, None, frontend(request, "a", &[])).unwrap();
        let id = task_id(&root);
        start(&mut db, id);
        let peer = Some((id, 1));
        match request {
            "cancelled" => {
                rpc(&mut db, None, "cancel", json!({"task_id":id})).unwrap();
            }
            "failed" => {
                call(
                    &mut db,
                    "finish",
                    json!({"task_id":id,"generation":1,"status":"needs_review"}),
                );
            }
            _ => {
                let child =
                    delegate_checked(&mut db, peer, delegation(&format!("{request}-child"), "b"))
                        .unwrap();
                if request == "waiting" {
                    rpc(&mut db, peer, "wait", json!({"task_id":task_id(&child)})).unwrap();
                    call(
                        &mut db,
                        "settled",
                        json!({"worker_id":id,"generation":1,"exited":false}),
                    );
                } else {
                    settle_after_exit(&mut db, id, 1);
                }
            }
        }
        let next = continuation(frontend("next", "a", &[request]), id);
        assert!(delegate_checked(&mut db, None, next)
            .unwrap_err()
            .to_string()
            .ends_with(status));
    }
}

#[tokio::test]
async fn managed_file_validation_does_not_reserve_missing_or_invalid_history() {
    use crate::history::{create_private_dir, prepare_history};
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().canonicalize().unwrap();
    let scope = cwd.join("scope");
    create_private_dir(&scope).unwrap();
    let journal = scope.join("journal.sqlite");
    let database = Db::start(journal.clone(), cwd.clone());
    let root = database
        .call(
            "authorized_call",
            envelope(None, "delegate", frontend("first", "a", &[])),
        )
        .await
        .unwrap();
    let id = task_id(&root);
    database
        .call("start_task", json!({"task_id":id}))
        .await
        .unwrap();
    database
        .call(
            "settled",
            json!({"worker_id":id,"generation":1,"exited":true}),
        )
        .await
        .unwrap();
    let next = envelope(
        None,
        "delegate",
        continuation(frontend("next", "a", &["first"]), id),
    );
    assert!(database
        .call("authorized_call", next.clone())
        .await
        .unwrap_err()
        .to_string()
        .contains("nodes"));
    let (path, _) = prepare_history(&scope, id, &cwd, false, None).unwrap();
    fs::write(path, b"not Pi history\n").unwrap();
    assert!(database
        .call("authorized_call", next)
        .await
        .unwrap_err()
        .to_string()
        .contains("invalid session header JSON"));
    let journal = Connection::open(journal).unwrap();
    assert_eq!(
        journal
            .query_row("SELECT count(*) FROM tasks", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn verified_completion_pins_the_exact_transcript_for_both_selectors() {
    use crate::{
        history::{create_private_dir, managed_history, prepare_history},
        pi_messages::user_message_fixture,
    };
    use std::fs;
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().canonicalize().unwrap();
    let scope = cwd.join("scope");
    create_private_dir(&scope).unwrap();
    let mut db = db();
    let first = frontend("first", "opaque", &["first"]);
    let receipt = delegate_checked(&mut db, None, first.clone()).unwrap();
    let key = task_id(&receipt);
    let (path, _) = prepare_history(&scope, key, &cwd, false, None).unwrap();
    let time = "2026-12-08T01:02:03.004Z";
    let header = json!({"type":"session","version":3,"id":"native-a","timestamp":time,"cwd":cwd});
    let message = |id, parent| json!({"type":"message","id":id,"parentId":parent,"timestamp":time,"message":user_message_fixture()});
    let older = format!("{header}\n{}\n", message("one", Value::Null));
    let full = format!("{older}{}\n", message("two", json!("one")));
    fs::write(&path, &full).unwrap();
    start(&mut db, key);
    let read = |key: &str| managed_history(&scope, key, &cwd);
    let settled =
        json!({"worker_id":key,"generation":1,"exited":true,"verified_native_id":"native-a"});
    db_call_with_session_check(&mut db, "settled", &settled, &read).unwrap();
    let status = envelope(
        None,
        "session_status",
        json!({"anchors":["first"],"session_id":key}),
    );
    let mut next = frontend("next", "opaque", &["first"]);
    for bad in [
        full.replace("native-a", "native-b"),
        older,
        "invalid\n".into(),
    ] {
        fs::write(&path, bad).unwrap();
        assert_eq!(
            db_call_with_session_check(&mut db, "authorized_call", &status, &read).unwrap()
                ["can_resume"],
            false
        );
        for selector in ["session_id", "task_id"] {
            let mut p = next.clone();
            p[selector] = json!(key);
            assert!(db_call_with_session_check(
                &mut db,
                "authorized_call",
                &envelope(None, "delegate", p),
                &read
            )
            .is_err());
        }
        assert_eq!(
            rpc(&mut db, None, "delegate", first.clone()).unwrap()["created"],
            false
        );
    }
    fs::write(&path, &full).unwrap();
    assert_eq!(
        db_call_with_session_check(&mut db, "authorized_call", &status, &read).unwrap()
            ["can_resume"],
        true
    );
    next["session_id"] = json!(key);
    next["anchors"] = json!(["first", "next"]);
    let successor = db_call_with_session_check(
        &mut db,
        "authorized_call",
        &envelope(None, "delegate", next),
        &read,
    )
    .unwrap();
    let id = task_id(&successor);
    start(&mut db, id);
    // A different native session at verified exit cannot attest these bytes,
    // and a later stale callback cannot repair the resulting missing witness.
    let mut exit = settled;
    exit["worker_id"] = json!(id);
    exit["verified_native_id"] = json!("native-b");
    db_call_with_session_check(&mut db, "settled", &exit, &read).unwrap();
    exit["verified_native_id"] = json!("native-a");
    assert_eq!(
        db_call_with_session_check(&mut db, "settled", &exit, &read).unwrap()["action"],
        "stale"
    );
    init_schema(&mut db).unwrap();
    let status = envelope(
        None,
        "session_status",
        json!({"anchors":["next"],"session_id":key}),
    );
    let info = db_call_with_session_check(&mut db, "authorized_call", &status, &read).unwrap();
    assert_eq!(info["status"], "completed");
    assert_eq!(info["can_resume"], false);
}

#[test]
fn migration_grandfathers_only_already_completed_rows() {
    let mut db = db();
    add_task(&db, "old", "old", "completed", 1, None);
    add_task(&db, "unfinished", "unfinished", "running", 1, None);
    db.execute("UPDATE tasks SET anchor='a'", []).unwrap();
    db.execute("ALTER TABLE tasks DROP COLUMN completion_sha256", [])
        .unwrap();
    init_schema(&mut db).unwrap();
    db.execute(
        "UPDATE tasks SET status='completed' WHERE id='unfinished'",
        [],
    )
    .unwrap();
    init_schema(&mut db).unwrap();
    let p = |id| continuation(frontend("next", "sample", &["a"]), id);
    assert!(delegate_checked(&mut db, None, p("unfinished")).is_err());
    assert!(rpc(&mut db, None, "delegate", p("old")).is_err()); // still requires valid managed history
    assert!(delegate_checked(&mut db, None, p("old")).is_ok());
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
        json!({"stopReason":"stop","content":[]}),
        json!({"stopReason":"stop","content":[{"type":"thinking","thinking":"private"}]}),
        json!({"stopReason":"toolUse","content":[{"type":"toolCall","name":"bash"}]}),
        json!({"stopReason":"error","errorMessage":"400: provider rejected request","content":[]}),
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
        json!({"task_id":"first","generation":1,"status":"completed","result":"one","exited":true}),
    );
    call(
        &mut db,
        "finish",
        json!({"task_id":"second","generation":1,"status":"completed","result":"two","exited":true}),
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
        init_schema(&mut db).unwrap();
        add_task(&db, "uncertain", "request", "running", 8, None);
        call(&mut db, "recover", json!({}));
    }
    let mut db = Connection::open(&path).unwrap();
    init_schema(&mut db).unwrap();
    assert_eq!(
        call(&mut db, "task_runtime", json!({"task_id":"uncertain"}))["generation"],
        9
    );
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
fn migration_preserves_legacy_rows_without_inventing_session_mappings() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,request_id TEXT UNIQUE NOT NULL,prompt TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL DEFAULT 'null',anchor TEXT,generation INTEGER NOT NULL DEFAULT 0,wait_request_id TEXT,settled INTEGER NOT NULL DEFAULT 0,owner_worker_id TEXT,obsolete TEXT);
        CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,task_id TEXT NOT NULL,status TEXT NOT NULL,result TEXT NOT NULL,anchor TEXT,acked INTEGER NOT NULL DEFAULT 0,claimed_by TEXT);
        INSERT INTO tasks(id,request_id,prompt,status,anchor,generation,wait_request_id,settled,owner_worker_id) VALUES
            ('legacy-root','root-req','old root','waiting','branch-a',2,'child-req',1,NULL),
            ('legacy-child','child-req','old child','running',NULL,1,NULL,0,'legacy-root'),
            ('earlier-child','earlier-req','old completed child','completed',NULL,1,NULL,1,'legacy-root'),
            ('earlier-root','old-req','old completed root','completed','branch-a',1,NULL,1,NULL);
        UPDATE tasks SET obsolete='historical' WHERE id='earlier-root';
        INSERT INTO events(task_id,status,result,anchor,acked,claimed_by) VALUES
            ('earlier-child','completed','\"evidence\"',NULL,0,'legacy-root');").unwrap();
    init_schema(&mut db).unwrap();
    init_schema(&mut db).unwrap();
    let root = json!({"task_id":"legacy-root"});
    let child = json!({"task_id":"legacy-child"});
    let before = call(&mut db, "task_runtime", root.clone());
    assert_eq!(
        before,
        json!({"status":"waiting","wait_request_id":"child-req","generation":2})
    );
    let child_before = call(&mut db, "task_runtime", child.clone());
    assert_eq!(child_before["status"], "running");
    for (id, generation, req) in [
        ("legacy-root", 2, "child-req"),
        ("legacy-child", 1, "new-req"),
    ] {
        let params = delegation(req, "opaque");
        assert!(rpc(&mut db, Some((id, generation)), "delegate", params).is_err());
    }
    call(&mut db, "recover", json!({}));
    assert!(rpc(
        &mut db,
        None,
        "delegate",
        frontend("root-req", "opaque", &["branch-a"])
    )
    .unwrap_err()
    .to_string()
    .contains("no session mapping"));
    let mut resume = frontend("new", "opaque", &["branch-a"]);
    resume["task_id"] = json!("earlier-root");
    assert!(rpc(&mut db, None, "delegate", resume)
        .unwrap_err()
        .to_string()
        .contains("no session mapping"));
    assert_eq!(
        call(&mut db, "task_runtime", root),
        json!({"status":"needs_review","wait_request_id":null,"generation":3})
    );
    assert_eq!(
        call(&mut db, "task_runtime", child),
        json!({"status":"needs_review","wait_request_id":null,"generation":2})
    );
    let view = rpc(
        &mut db,
        None,
        "task_status",
        json!({"anchors":["branch-a"]}),
    )
    .unwrap();
    assert_eq!(view["tasks"][0]["task_id"], "legacy-root");
    assert_eq!(view["tasks"][1]["task_id"], "earlier-root");
    let event = call(&mut db, "poll", json!({"anchor":1}));
    assert_eq!(
        event["event"]["result"]["unacknowledged_events"][0]["result"],
        "evidence"
    );
    let fresh = rpc(&mut db, None, "delegate", frontend("fresh", "opaque", &[])).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT obsolete FROM tasks WHERE id=?",
            [fresh["task_id"].as_str().unwrap()],
            |r| r.get::<_, Option<String>>(0)
        )
        .unwrap(),
        None
    );
    assert_eq!(
        db.query_row(
            "SELECT obsolete FROM tasks WHERE id='earlier-root'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "historical"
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
    assert_eq!(
        parent,
        json!({
            "task_id":"parent","status":"needs_review","accepting_messages":false,"diagnostic":{
                "reason":"Task needs review; see the terminal event for details",
                "unacknowledged_events":[{
                    "event_id":event_id,"status":"completed","acked":false
                },{"event_id":2,"status":"needs_review","acked":false}]
            }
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
        json!({"task_id":"child","generation":1,"status":"completed","result":"child result","exited":true}),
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
        json!({"task_id":"child","generation":1,"status":"completed","result":"done","exited":true})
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
fn cleared_wait_requests_exit_without_publishing_a_terminal_event() {
    let mut db = db();
    let pg = started(&mut db, "parent", "p", None);
    let cg = started(&mut db, "child", "c", Some("parent"));
    let peer = Some(("parent", pg));
    let runtime = json!({"task_id":"parent"});
    let probe = json!({"worker_id":"parent","generation":pg,"status":"completed","exited":false});

    assert_eq!(
        rpc(&mut db, peer, "wait", json!({"task_id":"child"})).unwrap()["waiting"],
        true
    );
    assert_eq!(call(&mut db, "settled", probe.clone())["action"], "wait");
    // A live probe may use a runtime snapshot taken before the child clears the wait.
    assert_eq!(
        call(&mut db, "task_runtime", runtime.clone())["wait_request_id"],
        "c"
    );
    assert_eq!(
        settle_after_exit(&mut db, "child", cg)["resume"],
        json!(["parent"])
    );
    assert_eq!(
        call(&mut db, "settled", probe),
        json!({"action":"exit","worker_id":"parent","resume":[]})
    );

    for status in ["completed", "needs_review"] {
        for exited in [true, false] {
            let forged = json!({"task_id":"parent","status":status,"exited":exited});
            assert!(rpc(&mut db, peer, "settled", forged.clone())
                .unwrap_err()
                .to_string()
                .contains("not authorized"));
            assert!(rpc(&mut db, None, "settled", forged.clone()).is_err());
            assert!(rpc(&mut db, peer, "finish", forged).is_err());
        }
    }
    assert_eq!(
        call(&mut db, "task_runtime", runtime.clone()),
        json!({"status":"running","wait_request_id":null,"generation":pg})
    );
    assert_eq!(
        rpc(&mut db, None, "poll", json!({})).unwrap(),
        json!({"empty":true})
    );

    assert_eq!(settle_after_exit(&mut db, "parent", pg)["action"], "finish");
    assert_eq!(
        call(&mut db, "task_runtime", runtime)["status"],
        "completed"
    );
    let event = rpc(&mut db, None, "poll", json!({})).unwrap();
    assert_eq!(event["event"]["status"], "completed");
    assert_eq!(event["event"]["result"], "done");
    assert_eq!(settle_after_exit(&mut db, "parent", pg)["action"], "stale");
    assert_eq!(
        rpc(
            &mut db,
            None,
            "poll",
            json!({"anchor":event["event"]["event_id"]})
        )
        .unwrap(),
        json!({"empty":true})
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
fn authorization_is_connection_scoped_and_cancel_fences_worker_generation() {
    let mut db = db();
    let pg = started(&mut db, "parent", "p", None);
    started(&mut db, "child", "c", Some("parent"));
    let worker = Some(("parent", pg));
    assert!(rpc(&mut db, worker, "cancel", json!({"task_id":"other"})).is_err());
    assert!(rpc(&mut db, worker, "poll", json!({})).is_err());
    assert!(rpc(&mut db, None, "settled", json!({})).is_err());
    assert!(rpc(&mut db, None, "poll", json!({})).is_ok());
    assert_eq!(
        rpc(&mut db, worker, "cancel", json!({"task_id":"child"})).unwrap()["cancelled"],
        true
    );
    assert!(rpc(&mut db, Some(("child", 1)), "settled", json!({})).is_err());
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
        json!({"worker_id":"parent","generation":pg,"result":{"prior_responses":["first"],"final":"parent done"},"exited":true}),
    );
    assert_eq!(terminal["action"], "finish");
    let state = call(&mut db, "task_status", json!({"task_id":"parent"}));
    assert_eq!(
        state,
        json!({
            "task_id":"parent","status":"completed_with_unawaited","accepting_messages":false,"unawaited":[{"task_id":"child","status":"queued"}]
        })
    );
    let event = call(&mut db, "poll", json!({}));
    assert_eq!(
        event["event"]["result"],
        json!({
            "assistant_result":{"prior_responses":["first"],"final":"parent done"},"unawaited":[{"task_id":"child","status":"queued"}]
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
    // Read generation for the ephemeral join, never results or anchors.
    db.execute_batch("CREATE TABLE tasks(id TEXT PRIMARY KEY,status TEXT,owner_worker_id TEXT,generation INTEGER);
        CREATE TABLE events(id INTEGER PRIMARY KEY,task_id TEXT,status TEXT,acked INTEGER,claimed_by TEXT);
        INSERT INTO tasks VALUES('parent','running',NULL,1),('child','completed','parent',1),('other','completed',NULL,1);
        INSERT INTO events VALUES(1,'child','completed',1,'parent'),(2,'other','completed',0,NULL),
            (3,'child','completed',0,NULL);").unwrap();
    assert_eq!(
        call(&mut db, "task_status", json!({"task_id":"parent"})),
        json!({"task_id":"parent","status":"running","accepting_messages":false})
    );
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
fn status_snapshot_requires_running_and_current_receiving_generation() {
    let mut db = db();
    let live = crate::live::Registry::default();
    let (_lease, disconnect) = tokio::sync::watch::channel(());
    let mut endpoint = live.open("t", 2, 1, 1, disconnect);
    add_task(&db, "t", "req", "running", 1, None);
    db.execute("UPDATE tasks SET anchor='a'", []).unwrap();
    let snapshot = |db: &mut Connection, expected| {
        for p in [
            json!({"anchors":["a"]}),
            json!({"anchors":["a"],"task_id":"t"}),
        ] {
            let v = crate::store::store_call(
                db,
                "authorized_call",
                &envelope(None, "task_status", p),
                &|_| unreachable!(),
                &live,
            )
            .unwrap();
            let row = v["tasks"].get(0).unwrap_or(&v);
            assert_eq!(row["accepting_messages"], Value::Bool(expected));
            assert!(row.get("generation").is_none());
        }
    };
    snapshot(&mut db, false);
    db.execute("UPDATE tasks SET generation=2", []).unwrap();
    snapshot(&mut db, true);
    for status in [
        "queued",
        "waiting",
        "waiting_child",
        "resuming",
        "completed",
        "completed_with_unawaited",
        "needs_review",
        "cancelled",
    ] {
        db.execute("UPDATE tasks SET status=?", [status]).unwrap();
        snapshot(&mut db, false);
    }
    endpoint.rx.close();
    db.execute("UPDATE tasks SET status='running'", []).unwrap();
    snapshot(&mut db, false);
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
    assert_eq!(
        frontend,
        json!({"running_count":1,"pending_events":1,"tasks":[{"task_id":"branch-a","status":"running","accepting_messages":false}]})
    );
    let worker = call(&mut db, "task_status", json!({"worker_id":"branch-a"}));
    assert_eq!(
        worker,
        json!({"running_count":0,"pending_events":0,"tasks":[{"task_id":"child","status":"completed","accepting_messages":false,"unawaited":[{"task_id":"grandchild","status":"running"}]}]})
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
