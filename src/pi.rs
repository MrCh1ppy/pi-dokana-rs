use anyhow::{anyhow, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::time::Instant;
use tokio::{io::AsyncWriteExt, process::ChildStdin};

pub(crate) struct ToolActivity {
    pub(crate) call_id: String,
    pub(crate) kind: &'static str,
    pub(crate) payload: String,
    pub(crate) duration_ms: Option<u64>,
    pub(crate) outcome: Option<&'static str>,
}

#[derive(Default)]
pub(crate) struct ToolActivityTracker {
    active: HashMap<String, (String, Instant)>,
    finished: VecDeque<String>,
}

impl ToolActivityTracker {
    pub(crate) fn receive(&mut self, frame: &str) -> Vec<ToolActivity> {
        let Ok(event) = serde_json::from_str::<Value>(frame) else {
            return Vec::new();
        };
        match event["type"].as_str() {
            Some("tool_execution_start") => {
                let call_id = event["toolCallId"].as_str().unwrap_or_default();
                let tool = event["toolName"].as_str().unwrap_or_default();
                if !valid_call_id(call_id)
                    || tool == "delegate"
                    || self.active.contains_key(call_id)
                    || self.finished.iter().any(|id| id == call_id)
                {
                    return Vec::new();
                }
                let label = tool_label(tool).to_owned();
                if self.active.len() >= 128 {
                    return Vec::new();
                }
                self.active
                    .insert(call_id.to_owned(), (label.clone(), Instant::now()));
                vec![ToolActivity {
                    call_id: call_id.to_owned(),
                    kind: "tool_started",
                    payload: label,
                    duration_ms: None,
                    outcome: Some("running"),
                }]
            }
            Some("tool_execution_end") => {
                let call_id = event["toolCallId"].as_str().unwrap_or_default();
                if !valid_call_id(call_id) {
                    return Vec::new();
                }
                let Some((label, started)) = self.active.remove(call_id) else {
                    return Vec::new();
                };
                self.finished.push_back(call_id.to_owned());
                if self.finished.len() > 1024 {
                    self.finished.pop_front();
                }
                let failed = event["isError"] == true;
                vec![ToolActivity {
                    call_id: call_id.to_owned(),
                    kind: if failed {
                        "tool_failed"
                    } else {
                        "tool_finished"
                    },
                    payload: label,
                    duration_ms: Some(started.elapsed().as_millis().min(u64::MAX as u128) as u64),
                    outcome: Some(if failed { "failed" } else { "completed" }),
                }]
            }
            _ => Vec::new(),
        }
    }
}

fn valid_call_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

fn tool_label(tool: &str) -> &'static str {
    match tool {
        "read" | "read_file" => "读取文件",
        "write" | "write_file" => "写入文件",
        "edit" | "edit_file" => "编辑文件",
        "bash" | "shell" => "执行命令",
        "grep" | "find" | "ls" => "搜索工作区",
        "wait" => "等待子任务",
        "task_status" => "查询任务状态",
        "cancel" => "取消任务",
        "poll" => "接收任务事件",
        "ack" => "确认任务事件",
        _ => "其他工具",
    }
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
            Some("message_end") if event["message"]["role"] == "assistant" => {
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

pub(crate) fn safe_activity_text(value: &str) -> String {
    let mut safe = safe_error(value);
    for marker in ["https://", "http://", "ftp://"] {
        let mut search_from = 0;
        loop {
            let lower = safe.to_ascii_lowercase();
            let Some(relative) = lower[search_from..].find(marker) else {
                break;
            };
            let start = search_from + relative;
            let end = safe[start..]
                .find(|character: char| {
                    character.is_whitespace() || matches!(character, '"' | '\'' | ')' | ']' | '>')
                })
                .map(|offset| start + offset)
                .unwrap_or(safe.len());
            safe.replace_range(start..end, "[URL redacted]");
            search_from = start + "[URL redacted]".len();
        }
    }
    let mut output = Vec::new();
    for word in safe.split_whitespace() {
        let assignment = word.split_once('=').filter(|(name, _)| {
            !name.is_empty()
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
        });
        if let Some((name, _)) = assignment {
            output.push(format!("{name}=[redacted]"));
        } else {
            output.push(word.to_owned());
        }
    }
    output.join(" ")
}

#[cfg(test)]
mod activity_tests {
    use super::{safe_activity_text, ToolActivityTracker};

    #[test]
    fn tool_execution_events_pair_by_call_id_and_never_emit_arguments_or_results() {
        let mut tracker = ToolActivityTracker::default();
        let start = r#"{"type":"tool_execution_start","toolCallId":"call-1","toolName":"read","args":{"path":".env"}}"#;
        let started = tracker.receive(start);
        assert_eq!(started.len(), 1);
        assert_eq!(started[0].call_id, "call-1");
        assert_eq!(started[0].payload, "读取文件");
        assert!(tracker.receive(start).is_empty());
        let end = r#"{"type":"tool_execution_end","toolCallId":"call-1","toolName":"read","isError":true,"result":"OPENAI_API_KEY=secret https://host/path?key=hidden"}"#;
        let finished = tracker.receive(end);
        assert_eq!(finished.len(), 1);
        assert_eq!(finished[0].kind, "tool_failed");
        assert_eq!(finished[0].outcome, Some("failed"));
        assert!(!finished[0].payload.contains("secret"));
        assert!(tracker.receive(end).is_empty());
    }

    #[test]
    fn delegation_is_not_duplicated_as_a_generic_tool_activity() {
        let mut tracker = ToolActivityTracker::default();
        assert!(tracker
            .receive(r#"{"type":"tool_execution_start","toolCallId":"d-1","toolName":"delegate","args":{"prompt":"secret"}}"#)
            .is_empty());
        assert!(tracker
            .receive(r#"{"type":"tool_execution_end","toolCallId":"d-1","isError":false}"#)
            .is_empty());
    }

    #[test]
    fn free_text_sanitizer_redacts_environment_assignments_and_url_secrets() {
        let safe = safe_activity_text(
            "run with AWS_SECRET_ACCESS_KEY=topsecret https://user:pass@example.test/path?api_key=hidden",
        );
        assert!(!safe.contains("topsecret"));
        assert!(!safe.contains("user:pass"));
        assert!(!safe.contains("hidden"));
        assert!(safe.contains("AWS_SECRET_ACCESS_KEY=[redacted]"));
        assert!(safe.contains("[URL redacted]"));
    }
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
