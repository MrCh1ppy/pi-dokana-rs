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
    // One closed occurrence is retained for exact duplicate-end detection, never as history.
    occurrence: Occurrence,
    responses: Vec<String>,
    // Diagnostic evidence only: explicit provider failure at message_end, or a failed settlement.
    failed_tail: Option<Value>,
    settled_aborted: bool,
}
#[derive(Default)]
enum Occurrence {
    #[default]
    None,
    OpenAssistant,
    Closed(Value),
}
impl Messages {
    pub fn reset_observation(&mut self) {
        self.occurrence = Occurrence::None;
        self.settled_aborted = false;
    }
    pub fn augment_supervisor_failure(&self, diagnostic: &mut Value) {
        if let Some(tail) = &self.failed_tail {
            diagnostic["assistant_diagnostic"] = tail.clone();
        }
        self.attach_partials(diagnostic);
    }
    fn attach_partials(&self, diagnostic: &mut Value) {
        // An aborted real Pi run may skip the fence. Keep that observation even
        // if the supervisor (not the normal final-message path) publishes failure.
        if self.settled_aborted {
            diagnostic["aborted"] = json!(true);
        }
        if !self.responses.is_empty() {
            diagnostic["partial_responses"] = json!(self.responses);
        }
    }
    pub fn result(
        &mut self,
        task_id: &str,
        generation: i64,
        pid: Option<u32>,
        stderr: &[String],
    ) -> (String, Value) {
        let tail = match &self.occurrence {
            Occurrence::Closed(m) => Some(m),
            _ => None,
        };
        let (status, mut body) =
            pi_result(tail, self.settled_aborted, task_id, generation, pid, stderr);
        if status == "completed" {
            // `body` is the validated tail, not a fallback from earlier responses.
            if self.responses.len() > 1 {
                let prior = &self.responses[..self.responses.len() - 1];
                body = json!({"prior_responses": prior, "final": body});
            }
        } else {
            self.failed_tail = Some(body.clone()); // before partial responses are attached
            self.attach_partials(&mut body);
        }
        (status, body)
    }
}
pub(crate) enum Event {
    Settled,
    CompactionStarted,
    CompactionEnded,
    AgentStarted,
    Other,
}

impl Messages {
    pub(crate) fn receive(&mut self, event: &Value) -> Result<Event> {
        match event["type"].as_str() {
            Some("agent_start") => {
                self.reset_observation();
                return Ok(Event::AgentStarted);
            }
            Some("turn_start") => self.reset_observation(),
            Some("message_start") => {
                self.occurrence = if is_assistant_message(&event["message"]) {
                    Occurrence::OpenAssistant
                } else {
                    Occurrence::None
                };
            }
            Some("message_end") => {
                let m = &event["message"];
                if is_assistant_message(m) {
                    match &self.occurrence {
                        Occurrence::OpenAssistant => {
                            if let Some(text) = final_text(m) {
                                self.failed_tail = None;
                                self.responses.push(text);
                            } else if m["stopReason"] == "error" {
                                self.failed_tail = Some(assistant_diagnostic(Some(m), false));
                            }
                            self.occurrence = Occurrence::Closed(m.clone());
                        }
                        Occurrence::Closed(previous) => {
                            ensure!(previous == m, "conflicting Pi assistant message_end")
                        }
                        Occurrence::None => bail!("Pi assistant message_end without message_start"),
                    }
                } else {
                    self.reset_observation();
                }
            }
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
                self.settled_aborted = event["aborted"]
                    .as_bool()
                    .context("missing settled aborted flag")?;
                return Ok(Event::Settled);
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

fn final_text(m: &Value) -> Option<String> {
    let parts = m["content"].as_array()?;
    if !is_assistant_message(m)
        || m["stopReason"] != "stop"
        || parts.iter().any(|p| p["type"] == "toolCall")
    {
        return None;
    }
    let mut text = String::new();
    for part in parts.iter().filter(|p| p["type"] == "text") {
        text.push_str(part["text"].as_str()?);
    }
    (!text.trim().is_empty()).then_some(text)
}

pub(crate) fn pi_result(
    message: Option<&Value>,
    aborted: bool,
    task_id: &str,
    generation: i64,
    pid: Option<u32>,
    stderr: &[String],
) -> (String, Value) {
    if !aborted {
        if let Some(text) = message.and_then(final_text) {
            return ("completed".into(), json!(text));
        }
    }
    let mut diagnostic = assistant_diagnostic(message, aborted);
    diagnostic["aborted"] = json!(aborted);
    diagnostic["task_id"] = json!(task_id);
    diagnostic["generation"] = json!(generation);
    diagnostic["worker_pid"] = json!(pid);
    diagnostic["stderr"] = json!(stderr
        .iter()
        .map(|line| safe_error(line))
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>());
    ("needs_review".into(), diagnostic)
}

fn assistant_diagnostic(message: Option<&Value>, aborted: bool) -> Value {
    let stop_reason = message
        .and_then(|m| m["stopReason"].as_str())
        .unwrap_or("missing");
    let parts = message
        .and_then(|m| m["content"].as_array())
        .map(Vec::as_slice)
        .unwrap_or_default();
    let error = message
        .and_then(|m| m["errorMessage"].as_str())
        .map(safe_error);
    let reason = if aborted {
        "Pi agent run was aborted"
    } else if stop_reason == "error" {
        "Pi reported a provider/model error"
    } else if stop_reason == "missing" {
        "Pi settled without a final assistant message"
    } else if parts.iter().any(|p| p["type"] == "toolCall") && stop_reason == "stop" {
        "Pi settled with a tool call instead of a final assistant answer"
    } else if !parts
        .iter()
        .any(|p| p["type"] == "text" && p["text"].as_str().is_some_and(|s| !s.trim().is_empty()))
    {
        "Pi settled without final assistant text"
    } else {
        "Pi settled with a non-final assistant stop reason"
    };
    let content_types = parts
        .iter()
        .filter_map(|part| part["type"].as_str())
        .collect::<Vec<_>>();
    let provider = message.and_then(|m| m["provider"].as_str()).map(safe_error);
    let model = message.and_then(|m| m["model"].as_str()).map(safe_error);
    json!({
        "reason":reason,"error":error,"stop_reason":stop_reason,
        "content_types":content_types,"provider":provider,"model":model,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn(messages: &mut Messages, message: Value) {
        for event in [
            json!({"type":"turn_start"}),
            json!({"type":"message_start","message":{"role":message["role"],"content":[]}}),
            json!({"type":"message_end","message":message}),
            json!({"type":"message_end","message":message}),
            json!({"type":"turn_end","message":message,"toolResults":[]}),
        ] {
            messages.receive(&event).unwrap();
        }
    }
    fn answer(text: &str) -> Value {
        json!({"role":"assistant","timestamp":7,"stopReason":"stop","content":[{"type":"text","text":text}]})
    }
    #[test]
    fn stages_are_occurrences_not_timestamps_text_or_summary_echoes() {
        let mut m = Messages::default();
        let body = |m: &mut Messages| m.result("t", 1, None, &[]).1;
        m.receive(&json!({"type":"agent_start"})).unwrap();
        turn(&mut m, answer("A"));
        assert_eq!(body(&mut m), "A");
        turn(&mut m, answer("A"));
        assert_eq!(body(&mut m), json!({"prior_responses":["A"], "final":"A"}));
        m.receive(&json!({"type":"agent_end","messages":[answer("A"),answer("A")]}))
            .unwrap();
        m.receive(&json!({"type":"agent_start"})).unwrap();
        assert_eq!(body(&mut m)["partial_responses"], json!(["A", "A"]));
        let mut b = answer("");
        b["content"] = json!([{"type":"thinking","thinking":"hidden"},{"type":"text","text":" B "},{"type":"text","text":" C\n","textSignature":"opaque"}]);
        turn(&mut m, b);
        assert_eq!(
            body(&mut m),
            json!({"prior_responses":["A","A"], "final":" B  C\n"})
        );
        assert!(m
            .receive(&json!({"type":"message_end","message":answer("conflict")}))
            .is_err());
    }
    #[test]
    fn only_clean_stop_text_can_be_a_stage_or_final() {
        let mut m = Messages::default();
        turn(&mut m, answer("prior"));
        let mut tool = answer("progress");
        tool["content"]
            .as_array_mut()
            .unwrap()
            .push(json!({"type":"toolCall"}));
        let mut invalid = vec![
            tool,
            answer(" \n"),
            json!({"role":"toolResult","content":[{"type":"text","text":"tool output"}]}),
        ];
        for stop in [
            "pending", "toolUse", "length", "deferred", "error", "aborted",
        ] {
            let mut msg = answer("failed text");
            msg["stopReason"] = json!(stop);
            invalid.push(msg);
        }
        for msg in invalid {
            turn(&mut m, msg);
            let (status, diag) = m.result("t", 1, None, &[]);
            assert_eq!(status, "needs_review");
            assert_eq!(diag["partial_responses"], json!(["prior"]));
            assert!(!diag.to_string().contains("failed text"));
        }
        turn(&mut m, answer("retry succeeded"));
        let mut report = json!({});
        m.augment_supervisor_failure(&mut report);
        assert_eq!(
            report,
            json!({"partial_responses":["prior","retry succeeded"]})
        );
        assert_eq!(
            m.result("t", 1, None, &[]).1,
            json!({"prior_responses":["prior"],"final":"retry succeeded"})
        );
    }
    #[test]
    fn observed_provider_failure_survives_until_a_valid_answer_without_settlement() {
        let mut m = Messages::default();
        turn(&mut m, answer("A"));
        let mut progress = answer("progress");
        progress["stopReason"] = json!("toolUse");
        turn(&mut m, progress);
        assert!(m.failed_tail.is_none());
        let mut b = answer("private failed B");
        b["stopReason"] = json!("error");
        b["errorMessage"] = json!("fixture error; token=secret");
        turn(&mut m, b);
        let mut report = json!({});
        m.augment_supervisor_failure(&mut report);
        assert_eq!(report["partial_responses"], json!(["A"]));
        assert_eq!(report["assistant_diagnostic"]["stop_reason"], "error");
        assert_eq!(
            report["assistant_diagnostic"]["error"],
            "fixture error; token=[redacted]"
        );
        assert!(!report.to_string().contains("private failed B"));
        turn(&mut m, answer("retry succeeded"));
        let mut report = json!({});
        m.augment_supervisor_failure(&mut report);
        assert_eq!(report, json!({"partial_responses":["A","retry succeeded"]}));
    }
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
