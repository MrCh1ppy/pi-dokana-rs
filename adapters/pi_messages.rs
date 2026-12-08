//! Pi's native message format, shared by RPC event handling and session validation.

use anyhow::{ensure, Context, Result};
use serde_json::Value;

pub(crate) fn is_assistant_message(message: &Value) -> bool {
    message["role"] == "assistant"
}

pub(crate) fn is_conversation_message(message: &Value) -> Result<bool> {
    let kind = message["role"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .context("invalid Pi message")?;
    let is_user = kind == "user";
    let is_conversation = is_user || is_assistant_message(message);
    ensure!(
        !is_conversation
            || message["content"].is_array()
            || (is_user && message["content"].is_string()),
        "invalid Pi message content"
    );
    Ok(is_conversation)
}

#[cfg(test)]
pub(crate) fn user_message_fixture() -> Value {
    serde_json::json!({"role":"user","content":[{"type":"text","text":"test"}],"timestamp":0})
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn recognizes_conversation_and_rejects_invalid_message_shapes() {
        let assistant = json!({"role":"assistant", "content":[]});
        let tool_result = json!({"role":"toolResult", "content":[]});
        assert!(is_assistant_message(&assistant));
        assert!(!is_assistant_message(&tool_result));
        assert!(is_conversation_message(&assistant).unwrap());
        assert!(is_conversation_message(&json!({"role":"user", "content":"test"})).unwrap());
        assert!(!is_conversation_message(&tool_result).unwrap());
        for invalid in [
            json!({}),
            json!({"role":" "}),
            json!({"role":"assistant", "content":"test"}),
        ] {
            assert!(is_conversation_message(&invalid).is_err());
        }
    }
}
