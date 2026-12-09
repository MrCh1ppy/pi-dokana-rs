use crate::pi_rpc::{Command, Correlator, Record, Reply, StateSnapshot};
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::path::Path;
use tokio::{
    io::{AsyncWriteExt, BufReader, Lines},
    process::{ChildStdin, ChildStdout},
};

use crate::pi_messages::is_assistant_message;

pub(crate) async fn worker_state(
    input: &mut ChildStdin,
    output: &mut Lines<BufReader<ChildStdout>>,
) -> Result<StateSnapshot> {
    let (ticket, frame) = Command::State.frame()?;
    let mut rpc = Correlator::default();
    rpc.track(ticket, ());
    input.write_all(&frame).await?;
    let mut messages = Messages::default();
    while let Some(line) = output.next_line().await? {
        if let Record::Response(_, (), Reply::State(state)) = rpc.decode(&line, &mut messages)? {
            return Ok(state);
        }
    }
    bail!("Pi exited before confirming startup configuration");
}

pub(crate) fn verify_startup(
    state: &StateSnapshot,
    wanted_model: &str,
    wanted_thinking: &str,
    path: &Path,
    expected_session_id: Option<&str>,
) -> Result<()> {
    let model = &state.model;
    let thinking = state.thinking.as_deref();
    ensure!(
        model.as_deref() == Some(wanted_model) && thinking == Some(wanted_thinking),
        "Pi selected model={} thinking={}; expected model={wanted_model} thinking={wanted_thinking}",
        model.as_deref().unwrap_or("<missing>"),
        thinking.unwrap_or("<missing>"),
    );
    ensure!(
        Path::new(&state.session.file) == path,
        "Pi did not open the requested session path"
    );
    if let Some(id) = expected_session_id {
        ensure!(
            state.session.id == id,
            "Pi did not restore the existing session"
        );
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Messages {
    last_assistant: Option<Value>,
}

pub(crate) struct Settlement {
    message: Option<Value>,
    aborted: bool,
}
impl Settlement {
    pub fn result(
        self,
        task_id: &str,
        generation: i64,
        pid: Option<u32>,
        stderr: &[String],
    ) -> (String, Value) {
        pi_result(
            self.message.as_ref(),
            self.aborted,
            task_id,
            generation,
            pid,
            stderr,
        )
    }
}
pub(crate) enum Event {
    Settled(Settlement),
    CompactionStarted,
    CompactionEnded,
    AgentStarted,
    Other,
}

impl Messages {
    pub(crate) fn receive(&mut self, event: &Value) -> Result<Event> {
        match event["type"].as_str() {
            Some("agent_start") => {
                self.last_assistant = None;
                return Ok(Event::AgentStarted);
            }
            Some("message_end") => {
                self.last_assistant =
                    is_assistant_message(&event["message"]).then(|| event["message"].clone());
            }
            Some("message_start" | "turn_start") => self.last_assistant = None,
            Some("compaction_start" | "compaction_end") => {
                ensure!(
                    matches!(
                        event["reason"].as_str(),
                        Some("manual" | "overflow" | "threshold")
                    ),
                    "invalid Pi compaction reason"
                );
                return Ok(if event["type"] == "compaction_start" {
                    Event::CompactionStarted
                } else {
                    Event::CompactionEnded
                });
            }
            Some("agent_settled") => {
                return Ok(Event::Settled(Settlement {
                    message: self.last_assistant.clone(),
                    aborted: event["aborted"]
                        .as_bool()
                        .context("missing settled aborted flag")?,
                }));
            }
            _ => {}
        }
        Ok(Event::Other)
    }
}

/// Once stdin has closed we cannot reconcile a newly started run. Never
/// publish the earlier candidate if a nonconforming runtime starts one anyway.
pub(crate) fn check_shutdown(line: &str) -> Result<()> {
    let Ok(event) = serde_json::from_str::<Value>(line) else {
        return Ok(());
    };
    ensure!(
        !matches!(
            event["type"].as_str(),
            Some("agent_start" | "turn_start" | "message_start" | "message_end")
        ),
        "Pi resumed after final idle probe"
    );
    Ok(())
}

pub(crate) fn safe_error(value: &str) -> String {
    let mut safe = value.chars().take(512).collect::<String>();
    for marker in [
        "api_key",
        "api-key",
        "apikey",
        "access_token",
        "refresh_token",
        "authorization",
        "token",
    ] {
        let mut offset = 0;
        loop {
            let lower = safe.to_ascii_lowercase();
            let Some(found) = lower[offset..].find(marker) else {
                break;
            };
            let start = offset + found;
            let mut value_start = start + marker.len();
            while value_start < safe.len()
                && matches!(safe.as_bytes()[value_start], b' ' | b'\t' | b'\"' | b'\'')
            {
                value_start += 1;
            }
            if value_start >= safe.len() || !matches!(safe.as_bytes()[value_start], b'=' | b':') {
                offset = start + marker.len();
                continue;
            }
            value_start += 1;
            while value_start < safe.len()
                && matches!(safe.as_bytes()[value_start], b' ' | b'\t' | b'\"' | b'\'')
            {
                value_start += 1;
            }
            let end = safe[value_start..]
                .find([',', ';', '}', '\"', '\'', '\n'])
                .map(|n| value_start + n)
                .unwrap_or(safe.len());
            safe.replace_range(value_start..end, "[redacted]");
            offset = value_start + "[redacted]".len();
        }
    }
    let mut offset = 0;
    loop {
        let lower = safe.to_ascii_lowercase();
        let Some(found) = lower[offset..].find("bearer ") else {
            break;
        };
        let start = offset + found + "bearer ".len();
        let end = safe[start..]
            .find([' ', '\t', ',', ';', '\n', '\"', '\''])
            .map(|n| start + n)
            .unwrap_or(safe.len());
        safe.replace_range(start..end, "[redacted]");
        offset = start + "[redacted]".len();
    }
    safe
}

pub(crate) fn pi_result(
    message: Option<&Value>,
    aborted: bool,
    task_id: &str,
    generation: i64,
    pid: Option<u32>,
    stderr: &[String],
) -> (String, Value) {
    let stop_reason = message
        .and_then(|m| m["stopReason"].as_str())
        .unwrap_or("missing");
    let parts = message
        .and_then(|m| m["content"].as_array())
        .cloned()
        .unwrap_or_default();
    let text = parts
        .iter()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect::<Vec<_>>()
        .join("");
    let error = message
        .and_then(|m| m["errorMessage"].as_str())
        .map(safe_error);
    if !aborted && stop_reason == "stop" && !text.trim().is_empty() {
        return ("completed".into(), json!(text));
    }
    let reason = if aborted {
        "Pi agent run was aborted"
    } else if stop_reason == "error" {
        "Pi reported a provider/model error"
    } else if stop_reason == "missing" {
        "Pi settled without a final assistant message"
    } else if text.trim().is_empty() {
        "Pi settled without final assistant text"
    } else {
        "Pi settled with a non-final assistant stop reason"
    };
    let content_types = parts
        .iter()
        .filter_map(|part| part["type"].as_str())
        .collect::<Vec<_>>();
    let stderr = stderr
        .iter()
        .map(|line| safe_error(line))
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    let provider = message.and_then(|m| m["provider"].as_str()).map(safe_error);
    let model = message.and_then(|m| m["model"].as_str()).map(safe_error);
    (
        "needs_review".into(),
        json!({
            "reason":reason,"error":error,"stop_reason":stop_reason,"aborted":aborted,
            "content_types":content_types,"provider":provider,"model":model,
            "task_id":task_id,"generation":generation,"worker_pid":pid,
            "stderr":stderr,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_silent_config_or_session_substitution() {
        let path = Path::new("/example/history.jsonl");
        let state = |id, thinking, session| {
            json!({
                "model":{"provider":"provider","id":id},"thinkingLevel":thinking,
                "sessionFile":path,"sessionId":session,"isStreaming":false,"isCompacting":false,"pendingMessageCount":0,
            })
        };
        let verify = |state| {
            verify_startup(
                &StateSnapshot::decode(&state).unwrap(),
                "provider/exact",
                "max",
                path,
                Some("previous"),
            )
        };
        assert!(verify(state("exact", "max", "previous")).is_ok());
        assert!(verify(state("exact", "high", "previous")).is_err());
        assert!(verify(state("other", "max", "previous")).is_err());
        assert!(verify(state("exact", "max", "new")).is_err());
    }
}
