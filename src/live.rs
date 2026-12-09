//! Generation- and activation-bound capabilities. No native worker protocol here.
use crate::db_actor::Db;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{timeout_at, Instant},
};

pub(crate) const DEADLINE: Duration = Duration::from_secs(5);
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MessageKind {
    Steer,
    FollowUp,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Disposition {
    Queued,
    Handled,
}
pub(crate) enum Outcome {
    Accepted(Disposition),
    Refused(String),
}
#[derive(Debug, Serialize)]
pub(crate) struct MessageReceipt {
    task_id: String,
    rpc_id: String,
    disposition: Disposition,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum DeliveryStatus {
    NotSent,
    Unknown,
    Refused,
}
#[derive(Debug, Serialize)]
pub(crate) struct Failure {
    delivery_status: DeliveryStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rpc_id: Option<String>,
    #[serde(skip)]
    reason: String,
}
impl Failure {
    fn new(
        delivery_status: DeliveryStatus,
        task: &str,
        rpc_id: Option<String>,
        reason: String,
    ) -> Self {
        let task_id = (!task.is_empty()
            && task.len() <= 128
            && task
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c)))
        .then(|| task.into());
        Self {
            delivery_status,
            task_id,
            rpc_id,
            reason,
        }
    }
    pub fn not_sent(task: &str, reason: impl ToString) -> Self {
        Self::new(DeliveryStatus::NotSent, task, None, reason.to_string())
    }
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.delivery_status {
            DeliveryStatus::NotSent => write!(f, "message not sent: {}", self.reason),
            DeliveryStatus::Unknown => f.write_str(
                "delivery status unknown; do not retry; check task result or status first",
            ),
            DeliveryStatus::Refused => f.write_str(&self.reason),
        }
    }
}
type DeliveryResult = Result<MessageReceipt, Failure>;
#[derive(Clone, Copy, PartialEq, Eq)]
struct Epoch {
    generation: i64,
    activation: u64,
}
type Endpoint = (Epoch, mpsc::Sender<Delivery>);
#[derive(Clone, Default)]
pub(crate) struct Registry(Arc<Mutex<HashMap<String, Endpoint>>>);
#[derive(Clone)]
struct Permit {
    registry: Registry,
    task: String,
    epoch: Epoch,
}
pub(crate) struct Inbox {
    permit: Permit,
    pub rx: mpsc::Receiver<Delivery>,
}
impl Drop for Inbox {
    fn drop(&mut self) {
        let p = &self.permit;
        let mut map = p.registry.0.lock().unwrap();
        if map.get(&p.task).is_some_and(|e| e.0 == p.epoch) {
            map.remove(&p.task);
        }
    }
}
#[derive(Default, PartialEq)]
enum Phase {
    #[default]
    Unsent,
    Written,
    Withdrawn,
}
#[derive(Default)]
struct Progress {
    phase: Phase,
    rpc_id: Option<String>,
}
impl Progress {
    fn interrupted(&mut self, task: &str) -> Failure {
        let status = if self.phase == Phase::Written {
            DeliveryStatus::Unknown
        } else {
            self.phase = Phase::Withdrawn;
            DeliveryStatus::NotSent
        };
        Failure::new(
            status,
            task,
            self.rpc_id.clone(),
            "worker closed or timed out before write".into(),
        )
    }
}
pub(crate) struct Delivery {
    call: Value,
    pub kind: MessageKind,
    pub message: String,
    permit: Permit,
    progress: Arc<Mutex<Progress>>,
    reply: oneshot::Sender<DeliveryResult>,
    pub expires: Instant,
}
impl Delivery {
    // Order ID allocation against receipt withdrawal. The adapter owns the ID format.
    pub fn allocate_id(&self, allocate: impl FnOnce() -> String) -> Option<String> {
        let mut p = self.progress.lock().unwrap();
        if p.phase == Phase::Withdrawn {
            return None;
        }
        let id = allocate();
        p.rpc_id = Some(id.clone());
        Some(id)
    }
    pub async fn write_chunk<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        input: &mut W,
        bytes: &[u8],
    ) -> std::io::Result<usize> {
        use std::{future::poll_fn, pin::Pin, task::Poll};
        poll_fn(|cx| {
            // Hold no lock across Pending. Revocation and first positive write are totally ordered.
            let map = self.permit.registry.0.lock().unwrap();
            let mut p = self.progress.lock().unwrap();
            if p.phase == Phase::Withdrawn
                || Instant::now() >= self.expires
                || (p.phase == Phase::Unsent
                    && !map
                        .get(&self.permit.task)
                        .is_some_and(|e| e.0 == self.permit.epoch))
            {
                return Poll::Ready(Err(std::io::ErrorKind::TimedOut.into()));
            }
            let written = Pin::new(&mut *input).poll_write(cx, bytes);
            if matches!(written,Poll::Ready(Ok(n)) if n>0) {
                p.phase = Phase::Written;
            }
            written
        })
        .await
    }
    /// Dropping this future at a fence/cancel releases its still-unwritten receipt.
    pub async fn authorized(self, db: Db, generation: i64) -> Option<Self> {
        let permit = timeout_at(self.expires, db.call("authorized_call", self.call.clone()))
            .await
            .context("authorization deadline")
            .and_then(|r| r);
        match permit {
            Ok(p) if p["generation"] == generation => Some(self),
            Ok(_) => {
                self.not_sent("stale generation");
                None
            }
            Err(e) => {
                self.not_sent(e);
                None
            }
        }
    }
    pub fn not_sent(self, reason: impl std::fmt::Display) {
        let failure = Failure::new(
            DeliveryStatus::NotSent,
            &self.permit.task,
            self.progress.lock().unwrap().rpc_id.clone(),
            reason.to_string(),
        );
        let _ = self.reply.send(Err(failure));
    }
    pub fn respond(self, id: &str, outcome: Outcome) {
        let result = match outcome {
            Outcome::Accepted(disposition) => Ok(MessageReceipt {
                task_id: self.permit.task,
                rpc_id: id.into(),
                disposition,
            }),
            Outcome::Refused(reason) => Err(Failure::new(
                DeliveryStatus::Refused,
                &self.permit.task,
                Some(id.into()),
                reason,
            )),
        };
        let _ = self.reply.send(result);
    }
}
pub(crate) struct Receipt {
    task: String,
    progress: Arc<Mutex<Progress>>,
    rx: oneshot::Receiver<DeliveryResult>,
    expires: Instant,
}
impl Receipt {
    pub async fn wait(self) -> DeliveryResult {
        match timeout_at(self.expires, self.rx).await {
            Ok(Ok(r)) => r,
            _ => Err(self.progress.lock().unwrap().interrupted(&self.task)),
        }
    }
}
impl Registry {
    // Only called for authorized DB rows. Capacity is not part of this snapshot.
    pub fn receiving(&self, id: &str, generation: i64) -> bool {
        self.0
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|(epoch, tx)| epoch.generation == generation && !tx.is_closed())
    }
    pub fn revoke(&self, task: &str) {
        self.0.lock().unwrap().remove(task);
    }
    pub fn open(&self, id: &str, generation: i64, activation: u64) -> Inbox {
        let epoch = Epoch {
            generation,
            activation,
        };
        let (tx, rx) = mpsc::channel(64);
        self.0.lock().unwrap().insert(id.into(), (epoch, tx));
        Inbox {
            permit: Permit {
                registry: self.clone(),
                task: id.into(),
                epoch,
            },
            rx,
        }
    }
    pub async fn submit(&self, db: &Db, call: Value) -> Result<Receipt, Failure> {
        let id = call["params"]["task_id"].as_str().unwrap_or_default();
        let not_sent = |reason: &str| Failure::not_sent(id, reason);
        let endpoint = self.0.lock().unwrap().get(id).cloned();
        let expires = Instant::now() + DEADLINE;
        let permit = timeout_at(expires, db.call("authorized_call", call.clone()))
            .await
            .map_err(|_| not_sent("authorization timed out"))?
            .map_err(|e| not_sent(&e.to_string()))?;
        let (epoch, tx) = endpoint.ok_or_else(|| {
            not_sent("worker is not accepting messages (starting, settling or exited)")
        })?;
        if permit["generation"] != epoch.generation {
            return Err(not_sent("stale worker generation"));
        }
        let kind = serde_json::from_value(call["method"].clone())
            .map_err(|_| not_sent("invalid message method"))?;
        let message = call["params"]["message"]
            .as_str()
            .ok_or_else(|| not_sent("message required"))?
            .into();
        let task = id.to_owned();
        let (reply, rx) = oneshot::channel();
        let progress = Arc::new(Mutex::new(Progress::default()));
        tx.try_send(Delivery {
            permit: Permit {
                task: task.clone(),
                epoch,
                registry: self.clone(),
            },
            call,
            kind,
            message,
            progress: progress.clone(),
            reply,
            expires,
        })
        .map_err(|_| Failure::not_sent(&task, "worker inbox closed or full"))?;
        Ok(Receipt {
            task,
            progress,
            rx,
            expires,
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn receiving_snapshot_is_independent_of_remaining_capacity() {
        let registry = Registry::default();
        let _inbox = registry.open("t", 1, 1);
        let tx = registry.0.lock().unwrap()["t"].1.clone();
        let _held = tx.try_reserve_many(tx.max_capacity()).unwrap();
        assert_eq!(tx.capacity(), 0);
        assert!(registry.receiving("t", 1));
    }
    #[tokio::test]
    async fn stale_or_withdrawn_input_cannot_start_writing() {
        let registry = Registry::default();
        let old = registry.open("t", 1, 1);
        let (reply, rx) = oneshot::channel();
        let progress = Arc::new(Mutex::new(Progress::default()));
        let msg = Delivery {
            permit: old.permit.clone(),
            kind: MessageKind::Steer,
            message: "PRIVATE".into(),
            call: Value::Null,
            progress: progress.clone(),
            reply,
            expires: Instant::now() + DEADLINE,
        };
        msg.allocate_id(|| "native".into()).unwrap();
        let next = registry.open("t", 1, 2);
        drop(old);
        assert!(msg.write_chunk(&mut tokio::io::sink(), b"x").await.is_err());
        assert!(registry.0.lock().unwrap().contains_key("t"));
        let receipt = Receipt {
            task: "t".into(),
            progress,
            rx,
            expires: Instant::now(),
        };
        assert_eq!(
            serde_json::json!(receipt.wait().await.unwrap_err()),
            serde_json::json!({"delivery_status":"not_sent","task_id":"t","rpc_id":"native"})
        );
        assert!(msg.allocate_id(|| panic!("withdrawn")).is_none());
        drop(next);
    }
}
