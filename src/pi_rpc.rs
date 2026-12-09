//! Native JSONL wire adapter. Metadata stays in the worker actor; ID/command
//! validation is identical for startup, prompts, live inputs and final probes.
use crate::{
    live::{Disposition, MessageKind, Outcome},
    pi::{safe_error, Event, Messages},
};
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(1);
pub(crate) enum Command<'a> {
    State,
    Prompt(&'a str),
    Input(MessageKind, &'a str),
}
pub(crate) struct Ticket {
    pub id: String,
    method: &'static str,
}
pub(crate) enum Reply {
    State(StateSnapshot),
    Started,
    Input(Outcome),
}
pub(crate) enum Record<T> {
    Response(String, T, Reply),
    Event(Event),
}
impl Command<'_> {
    pub fn input_id() -> String {
        Self::id("input")
    }
    pub fn input_frame(kind: MessageKind, message: &str, id: String) -> Result<(Ticket, Vec<u8>)> {
        Command::Input(kind, message).encode(Some(id))
    }
    fn id(prefix: &str) -> String {
        format!("dokana-{prefix}-{}", NEXT.fetch_add(1, Ordering::Relaxed))
    }
    pub fn frame(self) -> Result<(Ticket, Vec<u8>)> {
        self.encode(None)
    }
    fn encode(self, allocated: Option<String>) -> Result<(Ticket, Vec<u8>)> {
        let (method, text, prefix) = match self {
            Self::State => ("get_state", None, "state"),
            Self::Prompt(s) => ("prompt", Some(s), "prompt"),
            Self::Input(k, s) => (
                match k {
                    MessageKind::Steer => "steer",
                    MessageKind::FollowUp => "follow_up",
                },
                Some(s),
                "input",
            ),
        };
        let id = allocated.unwrap_or_else(|| Self::id(prefix));
        let mut frame = json!({"id":id,"type":method});
        if let Some(text) = text {
            frame["message"] = json!(text);
        }
        let mut bytes = serde_json::to_vec(&frame)?;
        bytes.push(b'\n');
        Ok((Ticket { id, method }, bytes))
    }
}
pub(crate) struct Correlator<T>(HashMap<String, (&'static str, T)>);
impl<T> Default for Correlator<T> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}
impl<T> Correlator<T> {
    pub fn track(&mut self, t: Ticket, meta: T) {
        self.0.insert(t.id, (t.method, meta));
    }
    pub fn forget(&mut self, mut obsolete: impl FnMut(&T) -> bool) {
        self.0.retain(|_, (_, meta)| !obsolete(meta));
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn decode(&mut self, line: &str, messages: &mut Messages) -> Result<Record<T>> {
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            return Ok(Record::Event(Event::Other));
        };
        Ok(match self.resolve(&record)? {
            Some((id, request, reply)) => Record::Response(id, request, reply),
            None => Record::Event(messages.receive(&record)?),
        })
    }
    fn resolve(&mut self, r: &Value) -> Result<Option<(String, T, Reply)>> {
        if r["type"] != "response" {
            return Ok(None);
        }
        let Some(id) = r["id"].as_str() else {
            return Ok(None);
        };
        let Some(&(method, _)) = self.0.get(id) else {
            return Ok(None);
        };
        ensure!(
            r["command"] == method,
            "mismatched Pi {method} response command"
        );
        let ok = r["success"].as_bool().context("invalid Pi success field")?;
        let reply = if !ok {
            let reason = r["error"].as_str().context("missing Pi rejection reason")?;
            if matches!(method, "steer" | "follow_up") {
                // Native errors can quote commands, credentials, or the entire prompt.
                // Emit only fixed descriptions, never interpolate any native text.
                let public = if reason.starts_with("Extension command \"") && reason.ends_with("\" cannot be queued. Use prompt() or execute the command when not streaming.") {
                    "extension commands cannot be queued"
                } else { "input refused" };
                Reply::Input(Outcome::Refused(format!("Pi rejected {method}: {public}")))
            } else {
                bail!("Pi rejected {method}: {}", safe_error(reason))
            }
        } else {
            match method {
                "get_state" => Reply::State(StateSnapshot::decode(&r["data"])?),
                "prompt" if r["data"]["disposition"] == "started" => Reply::Started,
                "steer" | "follow_up" => {
                    Reply::Input(Outcome::Accepted(match r["data"]["disposition"].as_str() {
                        Some("queued") => Disposition::Queued,
                        Some("handled") => Disposition::Handled,
                        _ => bail!("invalid Pi input disposition"),
                    }))
                }
                _ => bail!("invalid Pi {method} response"),
            }
        };
        let (_, meta) = self.0.remove(id).unwrap();
        Ok(Some((id.into(), meta, reply)))
    }
}
#[derive(Debug, PartialEq)]
pub(crate) struct Session {
    pub id: String,
    pub file: String,
}
pub(crate) struct StateSnapshot {
    pub session: Session,
    pub model: Option<String>,
    pub thinking: Option<String>,
    streaming: bool,
    compacting: bool,
    pending: u64,
}
impl Session {
    fn identity(v: &Value) -> Result<Self> {
        Ok(Self {
            id: v["sessionId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .context("missing Pi sessionId")?
                .into(),
            file: v["sessionFile"]
                .as_str()
                .context("missing Pi sessionFile")?
                .into(),
        })
    }
}
impl StateSnapshot {
    pub fn decode(v: &Value) -> Result<Self> {
        Ok(Self {
            session: Session::identity(v)?,
            model: v["model"]["provider"]
                .as_str()
                .zip(v["model"]["id"].as_str())
                .map(|(p, id)| format!("{p}/{id}")),
            thinking: v["thinkingLevel"].as_str().map(str::to_owned),
            streaming: v["isStreaming"].as_bool().context("invalid isStreaming")?,
            compacting: v["isCompacting"]
                .as_bool()
                .context("invalid isCompacting")?,
            pending: v["pendingMessageCount"]
                .as_u64()
                .context("invalid pendingMessageCount")?,
        })
    }
    pub fn idle_for(&self, session: &Session) -> Result<bool> {
        ensure!(
            &self.session == session,
            "Pi probe session identity changed"
        );
        if self.streaming || self.compacting {
            return Ok(false);
        }
        ensure!(self.pending == 0, "Pi idle with undelivered input");
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn malformed_correlated_payload_does_not_retire_ticket() {
        for cmd in [Command::State, Command::Input(MessageKind::Steer, "one")] {
            let (ticket, _) = cmd.frame().unwrap();
            let line = json!({"type":"response","id":ticket.id,"command":ticket.method,"success":true,"data":{"sessionId":"s","sessionFile":"f","pendingMessageCount":"0","isCompacting":false,"isStreaming":false,"disposition":"started"}}).to_string();
            let mut rpc = Correlator::default();
            rpc.track(ticket, ());
            assert!(rpc.decode(&line, &mut Messages::default()).is_err());
            assert_eq!(rpc.len(), 1);
        }
    }
}
