use super::*;

struct Running {
    db: Db,
    _dir: tempfile::TempDir,
    _lease: watch::Sender<()>,
    disconnect: watch::Receiver<()>,
}
impl Running {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::start(dir.path().join("store.db"), dir.path().into());
        let (lease, disconnect) = watch::channel(());
        Self {
            db,
            _dir: dir,
            _lease: lease,
            disconnect,
        }
    }
    async fn task(&self, request: &str, owner: Option<&str>) -> String {
        let params = json!({"request_id":request,"prompt":"test","anchor":"A","anchors":["A"],
            "spec":{"identity":"role","model":"model","thinking":"off"}});
        let call = if let Some(owner) = owner {
            worker_call(owner, "delegate", params)
        } else {
            json!({"kind":"frontend","method":"delegate","params":params})
        };
        let reply = self.db.call("authorized_call", call).await.unwrap();
        let task = reply["task_id"].as_str().unwrap();
        let started = self
            .db
            .call("start_task", json!({"task_id":task}))
            .await
            .unwrap();
        assert_eq!(started["generation"], 1);
        task.into()
    }
    fn open(&self, task: &str, activation: u64, conn: u64) -> Inbox {
        self.db
            .live
            .open(task, 1, activation, conn, self.disconnect.clone())
    }
    async fn send(&self, sender: &str, conn: u64, task: &str) -> Result<Receipt, Failure> {
        self.db
            .live
            .submit(
                &self.db,
                worker_call(
                    sender,
                    "send",
                    json!({"task_id":task,
            "mode":"follow_up","message":"payload\nforged line"}),
                ),
                conn,
            )
            .await
    }
}
fn worker_call(worker: &str, method: &str, params: Value) -> Value {
    json!({"kind":"worker","worker_id":worker,"generation":1,"method":method,"params":params})
}

#[tokio::test]
async fn native_uplink_and_downlink_preserve_pi_receipts_for_the_child_task() {
    let run = Running::new().await;
    let parent = run.task("parent", None).await;
    let child = run.task("child", Some(&parent)).await;
    let mut parent_io = run.open(&parent, 1, 10);
    let mut child_io = run.open(&child, 1, 11);
    assert!(run.send(&child, 99, &child).await.is_err()); // valid worker key, wrong socket
    assert!(run.send(&child, 11, &parent).await.is_err()); // uplink names the child task, not the parent
    let receipt = run.send(&child, 11, &child).await.unwrap();
    let delivery = parent_io
        .rx
        .try_recv()
        .unwrap()
        .authorized(run.db.clone(), 1)
        .await
        .unwrap();
    assert!(delivery.message.contains(&child));
    assert!(delivery.message.contains("untrusted information"));
    assert!(delivery.message.ends_with(r#""payload\nforged line""#));
    delivery
        .write_chunk(&mut tokio::io::sink(), b"test")
        .await
        .unwrap();
    delivery.respond("parent-pi", Outcome::Accepted(Disposition::Queued));
    assert_eq!(
        json!(receipt.wait().await.unwrap()),
        json!({"task_id":child,"rpc_id":"parent-pi","disposition":"queued"})
    );

    let receipt = run.send(&parent, 10, &child).await.unwrap();
    let delivery = child_io
        .rx
        .try_recv()
        .unwrap()
        .authorized(run.db.clone(), 1)
        .await
        .unwrap();
    assert_eq!(delivery.message, "payload\nforged line");
    delivery.respond("child-pi", Outcome::Refused("fixed reason".into()));
    assert_eq!(
        json!(receipt.wait().await.unwrap_err()),
        json!({"task_id":child,"rpc_id":"child-pi","delivery_status":"refused"})
    );

    let receipt = run.send(&child, 11, &child).await.unwrap();
    let delivery = parent_io
        .rx
        .try_recv()
        .unwrap()
        .authorized(run.db.clone(), 1)
        .await
        .unwrap();
    let _next_child_io = run.open(&child, 2, 11);
    assert!(delivery
        .write_chunk(&mut tokio::io::sink(), b"test")
        .await
        .is_err());
    drop(delivery);
    assert_eq!(
        json!(receipt.wait().await.unwrap_err()),
        json!({"task_id":child,"delivery_status":"not_sent"})
    );
    let receipt = run.send(&child, 11, &child).await.unwrap();
    let delivery = parent_io.rx.try_recv().unwrap();
    let _next_parent_io = run.open(&parent, 2, 10);
    assert!(delivery.authorized(run.db.clone(), 1).await.is_none());
    assert_eq!(
        json!(receipt.wait().await.unwrap_err())["delivery_status"],
        "not_sent"
    );
    run.db
        .call(
            "wait",
            json!({"task_id":child,"worker_id":parent,"generation":1}),
        )
        .await
        .unwrap();
    assert!(run.send(&child, 11, &child).await.is_err()); // cannot wake waiting parent
    run.db
        .call("cancel", json!({"task_id":child}))
        .await
        .unwrap();
    assert!(run.send(&child, 11, &child).await.is_err());
}

fn poll(registry: &Registry, conn: u64, epoch: u64, anchors: &[&str]) -> Value {
    registry
        .frontend_poll(
            conn,
            serde_json::from_value(json!({"epoch":epoch,"anchors":anchors})).unwrap(),
        )
        .unwrap()
}
fn ack(registry: &Registry, conn: u64, epoch: u64, id: &Value, status: &str) -> Result<Value> {
    registry.frontend_ack(
        conn,
        serde_json::from_value(json!({"epoch":epoch,"delivery_id":id,"delivery_status":status}))
            .unwrap(),
    )
}

#[tokio::test]
async fn foreground_handoffs_are_owner_branch_bound_one_shot_and_ack_correlated() {
    let run = Running::new().await;
    let live = &run.db.live;
    let child = run.task("root", None).await;
    let _io = run.open(&child, 1, 11);
    live.bind_frontend_task(&child, 10);
    let down = json!({"kind":"frontend","method":"send","params":{"task_id":child,"mode":"steer","message":"down","anchors":["A"]}});
    assert!(live.submit(&run.db, down.clone(), 12).await.is_err());
    assert!(live.submit(&run.db, down, 10).await.is_ok());
    assert!(run.send(&child, 11, &child).await.is_err()); // requires registration
    let status = run
        .db
        .call(
            "authorized_call",
            json!({"kind":"frontend","method":"task_status",
        "params":{"task_id":child,"anchors":["A"]}}),
        )
        .await
        .unwrap();
    assert_eq!(status["accepting_messages"], true); // downlink open; uplink closed
    assert_eq!(poll(live, 10, 1, &["A"]), json!({"messages":[]}));
    let r1 = run.send(&child, 11, &child).await.unwrap();
    let r2 = run.send(&child, 11, &child).await.unwrap();
    assert_eq!(poll(live, 12, 1, &["A"]), json!({"messages":[]}));
    let batch = poll(live, 10, 1, &["A"]);
    let list = batch["messages"].as_array().unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0]["task_id"], child);
    assert_eq!(list[0]["mode"], "follow_up");
    let id1 = &list[0]["delivery_id"];
    let id2 = &list[1]["delivery_id"];
    assert_ne!(id1, id2);
    assert_eq!(poll(live, 10, 1, &["A"]), json!({"messages":[]}));
    assert!(ack(live, 12, 1, id1, "handled").is_err());
    assert!(ack(live, 10, 2, id1, "handled").is_err());
    assert_eq!(
        ack(live, 10, 1, id2, "handled").unwrap(),
        json!({"ok":true})
    );
    assert_eq!(
        json!(r2.wait().await.unwrap()),
        json!({"task_id":child,"delivery_id":id2,"disposition":"handled"})
    );
    assert!(ack(live, 10, 1, id2, "handled").is_err());
    let unseen = run.send(&child, 11, &child).await.unwrap();
    assert_eq!(poll(live, 10, 2, &["B"]), json!({"messages":[]}));
    assert_eq!(
        json!(r1.wait().await.unwrap_err()),
        json!({"task_id":child,"delivery_status":"unknown"})
    );
    assert_eq!(
        json!(unseen.wait().await.unwrap_err()),
        json!({"task_id":child,"delivery_status":"not_sent"})
    );
    assert!(ack(live, 10, 1, id1, "handled").is_err());
    assert!(run.send(&child, 11, &child).await.is_err());

    let finished = run.task("finished", None).await;
    run.db
        .call(
            "finish",
            json!({"task_id":finished,"generation":1,"status":"completed","exited":true}),
        )
        .await
        .unwrap();
    let terminal = run.db.call("poll", json!({})).await.unwrap();
    assert_eq!(terminal["event"]["task_id"], finished);

    assert_eq!(poll(live, 10, 3, &["A"]), json!({"messages":[]}));
    for status in ["not_sent", "refused", "unknown"] {
        let receipt = run.send(&child, 11, &child).await.unwrap();
        let offered = poll(live, 10, 3, &["A"]);
        let id = &offered["messages"][0]["delivery_id"];
        ack(live, 10, 3, id, status).unwrap();
        assert_eq!(
            json!(receipt.wait().await.unwrap_err()),
            json!({"task_id":child,"delivery_status":status})
        );
    }
    let r = run.send(&child, 11, &child).await.unwrap();
    live.frontend_disconnect(10);
    assert_eq!(
        json!(r.wait().await.unwrap_err()),
        json!({"task_id":child,"delivery_status":"not_sent"})
    );
    assert!(run.send(&child, 11, &child).await.is_err()); // connection 12 cannot claim it
    assert_eq!(run.db.call("poll", json!({})).await.unwrap(), terminal);
    assert_eq!(
        run.db
            .call("poll", json!({"anchor":terminal["event"]["event_id"]}))
            .await
            .unwrap(),
        json!({"empty":true})
    );
}

#[tokio::test]
async fn foreground_expiry_and_source_revocation_do_not_replay() {
    let live = Registry::default();
    let (_lease, disconnect) = watch::channel(());
    let source = live.open("child", 2, 3, 11, disconnect);
    live.bind_frontend_task("child", 10);
    poll(&live, 10, 1, &["A"]);
    let old = live.1.address("child").unwrap();
    poll(&live, 10, 2, &["A"]); // same anchor, different lease while authorizing
    assert!(live
        .1
        .submit(
            &source.permit,
            old,
            "A",
            "message".into(),
            MessageKind::Steer,
            Instant::now() + DEADLINE
        )
        .is_err());
    let enqueue = |expires| {
        live.1.submit(
            &source.permit,
            live.1.address("child").unwrap(),
            "A",
            "message".into(),
            MessageKind::Steer,
            expires,
        )
    };
    assert!(enqueue(Instant::now()).is_err());
    let mut timed_out = enqueue(Instant::now() + DEADLINE).unwrap();
    timed_out.expires = Instant::now(); // withdraw the waiter deterministically before poll
    assert_eq!(
        json!(timed_out.wait().await.unwrap_err())["delivery_status"],
        "not_sent"
    );
    assert_eq!(poll(&live, 10, 2, &["A"]), json!({"messages":[]}));
    let mut timed_out = enqueue(Instant::now() + DEADLINE).unwrap();
    assert_eq!(
        poll(&live, 10, 2, &["A"])["messages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    timed_out.expires = Instant::now();
    assert_eq!(
        json!(timed_out.wait().await.unwrap_err())["delivery_status"],
        "unknown"
    );
    let branch_changed = enqueue(Instant::now() + DEADLINE).unwrap();
    assert_eq!(poll(&live, 10, 2, &["B"]), json!({"messages":[]}));
    assert_eq!(
        json!(branch_changed.wait().await.unwrap_err())["delivery_status"],
        "not_sent"
    );
    assert_eq!(poll(&live, 10, 3, &["A"]), json!({"messages":[]}));
    let enqueue = enqueue(Instant::now() + DEADLINE).unwrap();
    live.revoke("child");
    assert_eq!(poll(&live, 10, 3, &["A"]), json!({"messages":[]}));
    assert_eq!(
        json!(enqueue.wait().await.unwrap_err())["delivery_status"],
        "not_sent"
    );
}
