//! Generation- and activation-bound capabilities. No native worker protocol here.
use crate::db_actor::Db;
use anyhow::{anyhow, ensure, Context, Result};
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
#[derive(Debug)]
pub(crate) enum Failure {
    NotSent(String),
    Unknown,
    Refused(String),
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSent(reason) => write!(f,"message not sent: {reason}"),
            Self::Unknown => f.write_str("delivery status unknown: worker closed or timed out after write began; do not retry"),
            Self::Refused(reason) => f.write_str(reason),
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
#[derive(PartialEq)]
enum Phase {
    Unsent,
    Written,
    Withdrawn,
}
pub(crate) struct Delivery {
    call: Value,
    pub kind: MessageKind,
    pub message: String,
    permit: Permit,
    phase: Arc<Mutex<Phase>>,
    reply: oneshot::Sender<DeliveryResult>,
    pub expires: Instant,
}
impl Delivery {
    pub async fn write_chunk<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        input: &mut W,
        bytes: &[u8],
    ) -> std::io::Result<usize> {
        use std::{future::poll_fn, pin::Pin, task::Poll};
        poll_fn(|cx| {
            // Hold no lock across Pending. Revocation and first positive write
            // are totally ordered, including a previously blocked pipe writer.
            let map = self.permit.registry.0.lock().unwrap();
            let mut phase = self.phase.lock().unwrap();
            if *phase == Phase::Withdrawn
                || Instant::now() >= self.expires
                || (*phase == Phase::Unsent
                    && !map
                        .get(&self.permit.task)
                        .is_some_and(|e| e.0 == self.permit.epoch))
            {
                return Poll::Ready(Err(std::io::ErrorKind::TimedOut.into()));
            }
            let written = Pin::new(&mut *input).poll_write(cx, bytes);
            if matches!(written,Poll::Ready(Ok(n)) if n>0) {
                *phase = Phase::Written;
            }
            written
        })
        .await
    }
    /// Revalidate off the IO path. Dropping this future at a fence/cancel
    /// immediately releases its still-unwritten receipt.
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
        let _ = self.reply.send(Err(Failure::NotSent(reason.to_string())));
    }
    pub fn respond(self, id: &str, outcome: Outcome) {
        let result = match outcome {
            Outcome::Accepted(disposition) => Ok(MessageReceipt {
                task_id: self.permit.task,
                rpc_id: id.into(),
                disposition,
            }),
            Outcome::Refused(reason) => Err(Failure::Refused(reason)),
        };
        let _ = self.reply.send(result);
    }
}
pub(crate) struct Receipt {
    phase: Arc<Mutex<Phase>>,
    rx: oneshot::Receiver<DeliveryResult>,
    expires: Instant,
}
impl Receipt {
    pub async fn wait(self) -> DeliveryResult {
        match timeout_at(self.expires, self.rx).await {
            Ok(Ok(r)) => r,
            _ => {
                let mut p = self.phase.lock().unwrap();
                if *p == Phase::Unsent {
                    *p = Phase::Withdrawn;
                    return Err(Failure::NotSent(
                        "worker closed or timed out before write".into(),
                    ));
                }
                Err(Failure::Unknown)
            }
        }
    }
}
impl Registry {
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
    pub async fn submit(&self, db: &Db, call: Value) -> Result<Receipt> {
        let id = call["params"]["task_id"].as_str().unwrap_or_default();
        let endpoint = self.0.lock().unwrap().get(id).cloned();
        let expires = Instant::now() + DEADLINE;
        let permit = timeout_at(expires, db.call("authorized_call", call.clone()))
            .await
            .map_err(|_| anyhow!("message not sent: authorization timed out"))?
            .map_err(|e| anyhow!("message not sent: {e}"))?;
        let (epoch, tx) = endpoint.ok_or_else(|| {
            anyhow!(
                "message not sent: worker is not accepting messages (starting, settling or exited)"
            )
        })?;
        ensure!(
            permit["generation"] == epoch.generation,
            "message not sent: stale worker generation"
        );
        let kind = serde_json::from_value(call["method"].clone())?;
        let message = call["params"]["message"]
            .as_str()
            .ok_or_else(|| anyhow!("message required"))?
            .into();
        let (reply, rx) = oneshot::channel();
        let phase = Arc::new(Mutex::new(Phase::Unsent));
        tx.try_send(Delivery {
            permit: Permit {
                task: id.into(),
                epoch,
                registry: self.clone(),
            },
            call,
            kind,
            message,
            phase: phase.clone(),
            reply,
            expires,
        })
        .map_err(|_| anyhow!("message not sent: worker inbox closed or full"))?;
        Ok(Receipt { phase, rx, expires })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn stale_or_withdrawn_input_cannot_start_writing() {
        let registry = Registry::default();
        let old = registry.open("t", 1, 1);
        let (reply, rx) = oneshot::channel();
        let phase = Arc::new(Mutex::new(Phase::Unsent));
        let msg = Delivery {
            permit: old.permit.clone(),
            kind: MessageKind::Steer,
            message: "x".into(),
            call: Value::Null,
            phase: phase.clone(),
            reply,
            expires: Instant::now() + DEADLINE,
        };
        let next = registry.open("t", 1, 2);
        drop(old);
        assert!(msg.write_chunk(&mut tokio::io::sink(), b"x").await.is_err());
        assert!(registry.0.lock().unwrap().contains_key("t"));
        let receipt = Receipt {
            phase,
            rx,
            expires: Instant::now(),
        };
        assert!(receipt
            .wait()
            .await
            .unwrap_err()
            .to_string()
            .contains("not sent"));
        drop(next);
    }
}
