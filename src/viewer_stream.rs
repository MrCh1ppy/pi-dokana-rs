use std::{
    collections::VecDeque,
    sync::Arc,
    time::{Duration, Instant},
};

use serde_json::{json, Value};
use tokio::sync::{broadcast, Mutex};

const CAPACITY: usize = 512;
const TOKEN_TTL: Duration = Duration::from_secs(600);

#[derive(Clone)]
pub(crate) struct ViewerStream(Arc<Mutex<State>>, broadcast::Sender<()>);

struct State {
    scope: Vec<String>,
    token: String,
    expires: Instant,
    sequence: u64,
    events: VecDeque<Value>,
}

impl State {
    fn valid(&self, token: &str) -> bool {
        !self.token.is_empty() && self.token == token && Instant::now() < self.expires
    }
}

impl ViewerStream {
    pub(crate) fn new() -> Self {
        let (sender, _) = broadcast::channel(64);
        Self(
            Arc::new(Mutex::new(State {
                scope: Vec::new(),
                token: String::new(),
                expires: Instant::now(),
                sequence: 0,
                events: VecDeque::new(),
            })),
            sender,
        )
    }

    pub(crate) async fn set_scope(&self, anchors: Vec<String>) -> String {
        let mut state = self.0.lock().await;
        if anchors.is_empty() || !state.scope.iter().all(|anchor| anchors.contains(anchor)) {
            state.events.clear();
            state.sequence = 0;
        } else {
            state.events.retain(|event| {
                event["_scope_anchor"]
                    .as_str()
                    .is_some_and(|anchor| anchors.iter().any(|allowed| allowed == anchor))
            });
        }
        state.scope = anchors;
        state.token = random_token();
        state.expires = Instant::now() + TOKEN_TTL;
        let _ = self.1.send(());
        state.token.clone()
    }

    pub(crate) async fn revoke(&self) {
        let mut state = self.0.lock().await;
        state.token.clear();
        state.scope.clear();
        state.events.clear();
        state.sequence = 0;
        state.expires = Instant::now();
        let _ = self.1.send(());
    }

    pub(crate) async fn valid(&self, token: &str) -> bool {
        self.0.lock().await.valid(token)
    }

    #[cfg(test)]
    pub(crate) async fn publish(
        &self,
        anchor: Option<&str>,
        task_id: &str,
        kind: &str,
        payload: &str,
    ) {
        self.publish_for_root(anchor, None, task_id, kind, payload)
            .await;
    }

    pub(crate) async fn publish_for_root(
        &self,
        anchor: Option<&str>,
        root_id: Option<&str>,
        task_id: &str,
        kind: &str,
        payload: &str,
    ) {
        self.publish_details(anchor, root_id, task_id, kind, payload, None, None, None)
            .await;
    }

    pub(crate) async fn publish_tool_for_root(
        &self,
        anchor: Option<&str>,
        root_id: Option<&str>,
        task_id: &str,
        kind: &str,
        payload: &str,
        call_id: &str,
        duration_ms: Option<u64>,
        outcome: Option<&str>,
    ) {
        let call_id = call_id
            .bytes()
            .take(128)
            .filter(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
            .map(char::from)
            .collect::<String>();
        self.publish_details(
            anchor,
            root_id,
            task_id,
            kind,
            payload,
            Some(call_id),
            duration_ms,
            outcome,
        )
        .await;
    }

    async fn publish_details(
        &self,
        anchor: Option<&str>,
        root_id: Option<&str>,
        task_id: &str,
        kind: &str,
        payload: &str,
        call_id: Option<String>,
        duration_ms: Option<u64>,
        outcome: Option<&str>,
    ) {
        let mut state = self.0.lock().await;
        if anchor.is_none() {
            return;
        }
        state.sequence += 1;
        let seq = state.sequence;
        let status = match kind {
            "terminal" | "running" => payload,
            "tool_started" => "running",
            "tool_finished" => "completed",
            "tool_failed" => "needs_review",
            _ => kind,
        };
        let wait_target = (kind == "waiting" && !payload.is_empty()).then_some(payload);
        let payload = if kind == "delegated" {
            payload.to_owned()
        } else {
            safe_payload(payload)
        };
        state.events.push_back(json!({"seq":seq,"task_id":task_id,"root_id":root_id,"_scope_anchor":anchor,"type":kind,"status":status,"payload":payload,"wait_target":wait_target,"created_at":unix_time(),"call_id":call_id,"duration_ms":duration_ms,"outcome":outcome}));
        while state.events.len() > CAPACITY {
            state.events.pop_front();
        }
        let _ = self.1.send(());
    }

    pub(crate) async fn snapshot(&self, token: &str, cursor: u64, status: Vec<Value>) -> Option<Value> {
        let state = self.0.lock().await;
        // Status was fetched asynchronously; don't expose a replacement scope to the old token.
        if !state.valid(token) {
            return None;
        }
        let oldest = state
            .events
            .front()
            .and_then(|event| event["seq"].as_u64())
            .unwrap_or(state.sequence + 1);
        let gap = cursor.saturating_add(1) < oldest;
        let events: Vec<_> = state
            .events
            .iter()
            .filter(|event| {
                event["seq"].as_u64().unwrap_or(0) > cursor
                    && state
                        .scope
                        .iter()
                        .any(|anchor| event["_scope_anchor"] == *anchor)
            })
            .map(|event| {
                let mut visible = event.clone();
                visible.as_object_mut().unwrap().remove("_scope_anchor");
                visible
            })
            .collect();
        Some(json!({"events":events,"snapshot":status,"gap":gap,"next_cursor":state.sequence,"reset":gap}))
    }

    pub(crate) async fn anchors(&self) -> Vec<String> {
        self.0.lock().await.scope.clone()
    }

    pub(crate) async fn subscribe(&self) -> broadcast::Receiver<()> {
        self.1.subscribe()
    }

    pub(crate) async fn wait(
        &self,
        token: &str,
        cursor: u64,
        timeout: Duration,
        receiver: &mut broadcast::Receiver<()>,
    ) -> bool {
        if !self.valid(token).await {
            return false;
        }
        if self.0.lock().await.sequence > cursor {
            return true;
        }
        let remaining = {
            let state = self.0.lock().await;
            state
                .expires
                .saturating_duration_since(Instant::now())
                .min(timeout)
        };
        loop {
            tokio::select! {
                _ = tokio::time::sleep(remaining) => return false,
                result = receiver.recv() => match result {
                    Ok(()) | Err(broadcast::error::RecvError::Lagged(_)) => {
                        if !self.valid(token).await { return false; }
                        return true;
                    }
                    Err(broadcast::error::RecvError::Closed) => return false,
                }
            }
        }
    }
}

fn random_token() -> String {
    let mut bytes = [0u8; 32];
    if std::fs::File::open("/dev/urandom")
        .and_then(|mut file| std::io::Read::read_exact(&mut file, &mut bytes))
        .is_err()
    {
        return format!("{}-{}", std::process::id(), unix_time());
    }
    hex::encode(bytes)
}

fn unix_time() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn safe_payload(payload: &str) -> String {
    let cleaned: String = payload
        .chars()
        .filter(|c| !c.is_control())
        .take(500)
        .collect();
    crate::pi::safe_activity_text(&cleaned)
}
