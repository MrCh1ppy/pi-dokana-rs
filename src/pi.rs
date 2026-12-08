use anyhow::{anyhow, bail, ensure, Result};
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
) -> Result<Value> {
    input
        .write_all(b"{\"id\":\"dokana-startup\",\"type\":\"get_state\"}\n")
        .await?;
    while let Some(line) = output.next_line().await? {
        let Ok(reply) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if reply["type"] == "response" && reply["id"] == "dokana-startup" {
            ensure!(
                reply["success"] == true,
                "Pi rejected startup get_state: {}",
                reply["error"]
            );
            return Ok(reply["data"].clone());
        }
    }
    bail!("Pi exited before confirming startup configuration");
}

pub(crate) fn verify_startup(
    state: &Value,
    wanted_model: &str,
    wanted_thinking: &str,
    path: &Path,
    expected_session_id: Option<&str>,
) -> Result<()> {
    let model = state["model"]["provider"]
        .as_str()
        .zip(state["model"]["id"].as_str())
        .map(|(provider, id)| format!("{provider}/{id}"));
    let thinking = state["thinkingLevel"].as_str();
    ensure!(
        model.as_deref() == Some(wanted_model) && thinking == Some(wanted_thinking),
        "Pi selected model={} thinking={}; expected model={wanted_model} thinking={wanted_thinking}",
        model.as_deref().unwrap_or("<missing>"),
        thinking.unwrap_or("<missing>"),
    );
    ensure!(
        state["sessionFile"].as_str().map(Path::new) == Some(path),
        "Pi did not open the requested session path"
    );
    if let Some(id) = expected_session_id {
        ensure!(
            state["sessionId"].as_str() == Some(id),
            "Pi did not restore the existing session"
        );
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Messages {
    sequence: u64,
    prompt_id: Option<String>,
    last_assistant: Option<Value>,
}

pub(crate) enum Event<'a> {
    Settled {
        message: Option<&'a Value>,
        aborted: bool,
    },
    Other,
}

impl Messages {
    pub(crate) async fn prompt(&mut self, input: &mut ChildStdin, message: String) -> Result<()> {
        self.last_assistant = None;
        self.sequence += 1;
        let request_id = format!("dokana-prompt-{}", self.sequence);
        self.prompt_id = Some(request_id.clone());
        let frame = json!({"id":request_id,"type":"prompt","message":message});
        input
            .write_all(serde_json::to_string(&frame)?.as_bytes())
            .await?;
        input.write_all(b"\n").await?;
        input.flush().await?;
        Ok(())
    }

    pub(crate) fn receive(&mut self, line: &str) -> Result<Event<'_>> {
        let Ok(event) = serde_json::from_str::<Value>(line) else {
            return Ok(Event::Other);
        };
        match event["type"].as_str() {
            Some("response") if self.prompt_id.as_deref() == event["id"].as_str() => {
                self.prompt_id = None;
                if event["success"] != true {
                    return Err(anyhow!(
                        "Pi rejected prompt command: {}",
                        safe_error(event["error"].as_str().unwrap_or("unknown RPC error"))
                    ));
                }
                if event["data"]["disposition"] != "started" {
                    return Err(anyhow!(
                        "Pi prompt was not started (disposition {})",
                        event["data"]["disposition"].as_str().unwrap_or("missing")
                    ));
                }
            }
            Some("message_end") if is_assistant_message(&event["message"]) => {
                self.last_assistant = Some(event["message"].clone());
            }
            Some("agent_settled") => {
                return Ok(Event::Settled {
                    message: self.last_assistant.as_ref(),
                    aborted: event["aborted"] == true,
                });
            }
            _ => {}
        }
        Ok(Event::Other)
    }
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
                "sessionFile":path,"sessionId":session,
            })
        };
        let verify =
            |state| verify_startup(&state, "provider/exact", "max", path, Some("previous"));
        assert!(verify(state("exact", "max", "previous")).is_ok());
        assert!(verify(state("exact", "high", "previous")).is_err());
        assert!(verify(state("other", "max", "previous")).is_err());
        assert!(verify(state("exact", "max", "new")).is_err());
    }
}
