use crate::{db_actor::Db, viewer_stream::ViewerStream};
use serde_json::{json, Value};

#[tokio::test]
async fn scope_is_frontend_set_token_revocable_and_stream_is_bounded() {
    let stream = ViewerStream::new();
    let token = stream.set_scope(vec!["branch-a".into()]).await;
    assert!(stream.valid(&token).await);
    for n in 0..520 {
        stream
            .publish(Some("branch-a"), "task", "progress", &n.to_string())
            .await;
    }
    stream
        .publish(Some("branch-b"), "sibling", "progress", "hidden")
        .await;
    let events = stream.snapshot(&token, 0, vec![]).await.unwrap();
    assert_eq!(events["gap"], true);
    assert_eq!(events["events"].as_array().unwrap().len(), 511);
    assert!(!events.to_string().contains("sibling"));
    let replacement = stream.set_scope(vec!["branch-b".into()]).await;
    assert!(!stream.valid(&token).await);
    assert!(stream.snapshot(&token, 0, vec![]).await.is_none());
    let switched = stream.snapshot(&replacement, 0, vec![]).await.unwrap();
    assert_eq!(switched["events"].as_array().unwrap().len(), 0);
    assert_eq!(switched["next_cursor"], 0);
    assert!(stream.valid(&replacement).await);
    stream.revoke().await;
    assert!(!stream.valid(&replacement).await);
}

#[tokio::test]
async fn first_scope_keeps_only_matching_events_from_async_delegate_race() {
    let stream = ViewerStream::new();
    stream
        .publish(Some("branch-a"), "task-a", "delegated", "prompt")
        .await;
    stream
        .publish(Some("branch-b"), "task-b", "delegated", "sibling")
        .await;
    let token = stream.set_scope(vec!["branch-a".into()]).await;
    let page = stream.snapshot(&token, 0, vec![]).await.unwrap();
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
    assert!(page.to_string().contains("task-a"));
    assert!(!page.to_string().contains("task-b"));
}

#[tokio::test]
async fn wait_is_woken_by_event_and_scope_change() {
    let stream = ViewerStream::new();
    let token = stream.set_scope(vec!["a".into()]).await;
    let mut receiver = stream.subscribe().await;
    let waiting = {
        let stream = stream.clone();
        let token = token.clone();
        tokio::spawn(async move {
            stream
                .wait(&token, 0, std::time::Duration::from_secs(2), &mut receiver)
                .await
        })
    };
    tokio::task::yield_now().await;
    stream
        .publish_for_root(Some("a"), Some("root"), "id", "running", "")
        .await;
    assert!(waiting.await.unwrap());
    assert_eq!(
        stream.snapshot(&token, 0, vec![]).await.unwrap()["events"][0]["root_id"],
        "root"
    );
}

#[tokio::test]
async fn unrelated_viewer_payload_is_bounded_and_sensitive_text_redacted() {
    let stream = ViewerStream::new();
    let token = stream.set_scope(vec!["branch".into()]).await;
    stream
        .publish(
            Some("branch"),
            "id",
            "progress",
            "Authorization: Bearer very-secret\u{1b}[31m",
        )
        .await;
    let rendered = stream.snapshot(&token, 0, vec![]).await.unwrap().to_string();
    assert!(!rendered.contains("very-secret"));
    assert!(!rendered.contains('\u{1b}'));
}

#[tokio::test]
async fn expansion_replays_history_and_keeps_cursor_while_branch_switch_clears_it() {
    let stream = ViewerStream::new();
    let first = stream.set_scope(vec!["a".into()]).await;
    stream
        .publish(Some("a"), "old", "delegated", "old prompt")
        .await;
    let cursor = stream.snapshot(&first, 0, vec![]).await.unwrap()["next_cursor"]
        .as_u64()
        .unwrap();
    stream
        .publish(Some("sibling"), "hidden", "delegated", "hidden prompt")
        .await;
    stream
        .publish(Some("b"), "new", "delegated", "new prompt")
        .await;

    let expanded = stream.set_scope(vec!["b".into(), "a".into()]).await;
    assert!(!stream.valid(&first).await);
    let replay = stream.snapshot(&expanded, 0, vec![]).await.unwrap();
    assert_eq!(replay["gap"], false);
    assert_eq!(replay["events"].as_array().unwrap().len(), 2);
    assert_eq!(replay["events"][0]["payload"], "old prompt");
    assert_eq!(replay["events"][1]["payload"], "new prompt");
    let delta = stream.snapshot(&expanded, cursor, vec![]).await.unwrap();
    assert_eq!(delta["gap"], false);
    assert_eq!(delta["events"].as_array().unwrap().len(), 1);
    assert_eq!(delta["events"][0]["task_id"], "new");

    let narrowed = stream.set_scope(vec!["a".into()]).await;
    let replay = stream.snapshot(&narrowed, 0, vec![]).await.unwrap();
    assert_eq!(replay["events"], json!([]));
}

#[tokio::test]
async fn viewer_reads_exact_journal_prompt_and_resolves_only_visible_direct_children() {
    let db = Db::start(":memory:".into());
    let call = |method: &'static str, params: Value| db.call(method, params);
    let token = call("viewer_scope", json!({"anchors":["a"]})).await.unwrap()["token"].clone();
    let prompt = format!(
        "  KEY=demo\nhttps://user:pass@example.test\n{}\u{1b}\n",
        "中文 ".repeat(2000)
    );
    let parent = call(
        "delegate",
        json!({"request_id":"parent","prompt":prompt,"anchor":"a"}),
    )
    .await
    .unwrap()["task_id"]
        .clone();
    call("start_task", json!({"task_id":parent})).await.unwrap();
    let child = call(
        "delegate",
        json!({"request_id":"child","prompt":"child","worker_id":parent}),
    )
    .await
    .unwrap()["task_id"]
        .clone();
    call(
        "wait",
        json!({"request_id":"child","worker_id":parent,"generation":1}),
    )
    .await
    .unwrap();

    let page = call("observe", json!({"token":token})).await.unwrap();
    assert_eq!(page["events"][0]["payload"], prompt);
    assert_eq!(page["events"][2]["task_id"], child);
    assert_eq!(page["events"][2]["root_id"], parent);
    assert_eq!(page["events"][3]["task_id"], parent);
    assert_eq!(page["events"][3]["wait_target"], child);
    assert_eq!(page["snapshot"][0]["waiting_on"], "child");
    assert_eq!(page["snapshot"][0]["waiting_on_task_id"], child);

    let sibling = call(
        "delegate",
        json!({"request_id":"sibling","prompt":"sibling","anchor":"b"}),
    )
    .await
    .unwrap()["task_id"]
        .clone();
    for (request_id, owner, anchor) in [
        ("foreign", sibling, None),
        ("other-anchor", parent.clone(), Some("b")),
    ] {
        // Direct actor calls exercise visibility independently of RPC authorization.
        let hidden = call(
            "delegate",
            json!({"request_id":request_id,"prompt":"hidden","worker_id":owner,"anchor":anchor}),
        )
        .await
        .unwrap()["task_id"]
            .clone();
        call(
            "wait",
            json!({"request_id":request_id,"worker_id":parent,"generation":1}),
        )
        .await
        .unwrap();
        let page = call("viewer_snapshot", json!({"token":token})).await.unwrap();
        let last = page["events"].as_array().unwrap().last().unwrap();
        assert_eq!(last["type"], "waiting");
        assert_eq!(last["wait_target"], Value::Null);
        assert_eq!(page["snapshot"][0]["waiting_on_task_id"], Value::Null);
        assert!(!page.to_string().contains(hidden.as_str().unwrap()));
    }
}
