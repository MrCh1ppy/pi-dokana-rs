//! One-shot foreground offers; never part of the durable terminal event journal.
use super::*;
use std::{
    collections::{HashSet, VecDeque},
    sync::atomic::{AtomicU64, Ordering},
};

const CAPACITY: usize = 64;
static NEXT_DELIVERY: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
enum Lease {
    Text(String),
    Number(u64),
}
impl Lease {
    fn valid(&self) -> bool {
        match self {
            Self::Text(s) => !s.trim().is_empty() && s.len() <= 128,
            Self::Number(n) => *n < (1 << 53),
        }
    }
}
#[derive(Deserialize)]
pub(crate) struct FrontendPoll {
    anchors: HashSet<String>,
    epoch: Lease,
}
#[derive(Deserialize)]
pub(crate) struct FrontendAck {
    epoch: Lease,
    delivery_id: String,
    delivery_status: AckStatus,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum AckStatus {
    Queued,
    Handled,
    NotSent,
    Refused,
    Unknown,
}
#[derive(Serialize)]
pub(super) struct Message {
    delivery_id: String,
    task_id: String,
    message: String,
    mode: MessageKind,
}
struct Offer {
    id: String,
    task: String,
    source: Epoch,
    anchor: String,
    // Taken exactly once on poll. A subsequent poll never repeats this offer.
    message: Option<Message>,
    expires: Instant,
    progress: Arc<Mutex<Progress>>,
    reply: oneshot::Sender<DeliveryResult>,
}
pub(super) struct Address {
    pub(super) connection: u64,
    revision: Option<Arc<()>>,
}
impl Address {
    fn matches_window(&self, window: Option<&Window>) -> bool {
        match (&self.revision, window) {
            (Some(revision), Some(window)) => Arc::ptr_eq(revision, &window.revision),
            (None, None) => true,
            _ => false,
        }
    }
}
struct Window {
    epoch: Lease,
    // A distinct identity on every observed epoch transition, even if a client
    // accidentally cycles back to an earlier identifier.
    revision: Arc<()>,
    anchors: HashSet<String>,
    offers: VecDeque<Offer>,
}
#[derive(Default)]
struct State {
    owners: HashMap<String, u64>,
    windows: HashMap<u64, Window>,
}
#[derive(Clone, Default)]
pub(super) struct Frontends(Arc<Mutex<State>>);

impl Frontends {
    pub(super) fn bind(&self, task: &str, connection: u64) {
        self.0
            .lock()
            .unwrap()
            .owners
            .insert(task.into(), connection);
    }
    // The callback runs under the same lock that revokes the address on a
    // disconnect or epoch transition. Never retain this lock across Pending.
    pub(super) fn with_current<T>(
        &self,
        task: &str,
        address: &Address,
        f: impl FnOnce(bool) -> T,
    ) -> T {
        let state = self.0.lock().unwrap();
        let current = state.owners.get(task) == Some(&address.connection)
            && address.matches_window(state.windows.get(&address.connection));
        f(current)
    }
    pub(super) fn release(&self, task: &str) {
        // Outstanding offered items may still be ACKed truthfully after the
        // worker exits. Unoffered items are fenced by the source permit at poll.
        self.0.lock().unwrap().owners.remove(task);
    }
    pub(super) fn disconnect(&self, connection: u64) {
        let mut state = self.0.lock().unwrap();
        state.windows.remove(&connection);
        state.owners.retain(|_, owner| *owner != connection);
    }
    pub(super) fn address(&self, task: &str) -> Option<Address> {
        let state = self.0.lock().unwrap();
        let connection = *state.owners.get(task)?;
        let revision = state
            .windows
            .get(&connection)
            .map(|window| window.revision.clone());
        Some(Address {
            connection,
            revision,
        })
    }
    pub(super) fn submit(
        &self,
        source: &Permit,
        address: Address,
        anchor: &str,
        message: String,
        mode: MessageKind,
        expires: Instant,
    ) -> Result<Receipt, Failure> {
        let task = source.task.as_str();
        let fail = |reason| Failure::not_sent(task, reason);
        let mut state = self.0.lock().unwrap();
        if state.owners.get(task) != Some(&address.connection) {
            return Err(fail("owning foreground connection is gone"));
        }
        let window = state
            .windows
            .get_mut(&address.connection)
            .filter(|w| address.matches_window(Some(w)) && w.anchors.contains(anchor))
            .ok_or_else(|| fail("owning foreground branch is not receiving messages"))?;
        let now = Instant::now();
        if now >= expires {
            return Err(fail("delivery expired before offer"));
        }
        window.offers.retain(|offer| offer.expires > now);
        if window.offers.len() >= CAPACITY {
            return Err(fail("foreground inbox full"));
        }
        let id = format!(
            "dokana-live-{}",
            NEXT_DELIVERY.fetch_add(1, Ordering::Relaxed)
        );
        let progress = Arc::new(Mutex::new(Progress::default()));
        let (reply, rx) = oneshot::channel();
        window.offers.push_back(Offer {
            message: Some(Message {
                delivery_id: id.clone(),
                task_id: task.into(),
                message,
                mode,
            }),
            id,
            task: task.into(),
            source: source.epoch,
            anchor: anchor.into(),
            expires,
            progress: progress.clone(),
            reply,
        });
        Ok(Receipt {
            task: task.into(),
            progress,
            rx,
            expires,
            interruption: "foreground branch disconnected, changed or timed out before offer",
        })
    }
    pub(super) fn poll(
        &self,
        connection: u64,
        params: FrontendPoll,
        source_current: impl Fn(&str, Epoch) -> bool,
    ) -> Result<Vec<Message>> {
        ensure!(params.epoch.valid(), "invalid foreground epoch");
        let mut state = self.0.lock().unwrap();
        let window = state.windows.entry(connection).or_insert_with(|| Window {
            epoch: params.epoch.clone(),
            revision: Arc::new(()),
            anchors: HashSet::new(),
            offers: VecDeque::new(),
        });
        if window.epoch != params.epoch {
            window.epoch = params.epoch;
            window.revision = Arc::new(());
            window.offers.clear();
        }
        window.anchors = params.anchors;
        let mut messages = Vec::new();
        window.offers.retain_mut(|offer| {
            if offer.expires <= Instant::now() || !window.anchors.contains(&offer.anchor) {
                return false;
            }
            if offer.message.is_none() {
                return true;
            }
            let mut progress = offer.progress.lock().unwrap();
            if progress.phase != Phase::Unsent
                || offer.expires <= Instant::now()
                || !source_current(&offer.task, offer.source)
            {
                return false;
            }
            // Handoff is the point of uncertainty, not evidence that Pi accepted
            // it. The socket response can be delayed or lost after this point.
            progress.phase = Phase::Written;
            messages.push(offer.message.take().unwrap());
            true
        });
        Ok(messages)
    }
    pub(super) fn ack(&self, connection: u64, params: FrontendAck) -> Result<Value> {
        let mut state = self.0.lock().unwrap();
        let window = state
            .windows
            .get_mut(&connection)
            .filter(|w| w.epoch == params.epoch)
            .ok_or_else(|| anyhow!("stale foreground epoch"))?;
        let now = Instant::now();
        window.offers.retain(|offer| now < offer.expires);
        let index = window
            .offers
            .iter()
            .position(|offer| offer.id == params.delivery_id && offer.message.is_none())
            .ok_or_else(|| anyhow!("foreground delivery was not offered or has expired"))?;
        let offer = window.offers.remove(index).unwrap();
        let result = match params.delivery_status {
            AckStatus::Queued | AckStatus::Handled => Ok(MessageReceipt {
                task_id: offer.task,
                id: ReceiptId::DeliveryId(offer.id),
                disposition: match params.delivery_status {
                    AckStatus::Queued => Disposition::Queued,
                    _ => Disposition::Handled,
                },
            }),
            other => {
                let (status, reason) = match other {
                    AckStatus::NotSent => (
                        DeliveryStatus::NotSent,
                        "foreground did not submit this message to Pi",
                    ),
                    AckStatus::Refused => (
                        DeliveryStatus::Refused,
                        "foreground Pi refused this message",
                    ),
                    _ => (DeliveryStatus::Unknown, ""),
                };
                Err(Failure::new(status, &offer.task, None, reason.into()))
            }
        };
        let _ = offer.reply.send(result);
        Ok(json!({"ok":true}))
    }
}
