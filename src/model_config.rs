use anyhow::{anyhow, ensure, Context, Result};
use serde::Serialize;
use std::{env, fs, path::PathBuf};

#[derive(Debug, Serialize)]
pub(crate) struct ModelConfig {
    pub model: String,
    pub thinking: String,
}

impl ModelConfig {
    pub(crate) fn load(role: &str) -> Result<Self> {
        let path = env::var_os("HOME")
            .filter(|home| !home.is_empty())
            .map(PathBuf::from)
            .ok_or_else(|| anyhow!("HOME is required to locate ~/.pi/agent/pi-dokana.toml"))?
            .join(".pi/agent/pi-dokana.toml");
        let text = fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
        Self::parse(&text, role).map_err(|error| anyhow!("{}: {error}", path.display()))
    }

    fn parse(text: &str, role: &str) -> Result<Self> {
        let root: toml::Table =
            toml::from_str(text).map_err(|error| anyhow!("invalid TOML: {}", error.message()))?;
        let agent = root
            .get("agents")
            .and_then(|agents| agents.get(role))
            .ok_or_else(|| anyhow!("missing [agents.{role}]"))?;
        let field = |key| {
            agent
                .get(key)
                .and_then(toml::Value::as_str)
                .ok_or_else(|| anyhow!("[agents.{role}].{key} must be a string"))
        };
        let model = field("model")?;
        ensure!(
            model.split_once('/').is_some_and(|(provider, id)| {
                !provider.is_empty() && !provider.starts_with('-') && !id.is_empty()
            }) && !model.chars().any(|c| c.is_whitespace() || c.is_control()),
            "[agents.{role}].model must be a provider/model ID"
        );
        let thinking = field("thinking")?;
        ensure!(
            matches!(
                thinking,
                "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
            ),
            "[agents.{role}].thinking must be one of off, minimal, low, medium, high, xhigh, max"
        );
        Ok(Self {
            model: model.into(),
            thinking: thinking.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = r#"
        [agents.jester]
        model = "provider/model-a"
        thinking = "max"
        [agents.frontend-worker]
        model = "provider/org/model-b:free" # Keep the exact ID.
        thinking = "xhigh"
    "#;

    #[test]
    fn selects_exact_role_and_preserves_configured_values() {
        let jester = ModelConfig::parse(CONFIG, "jester").unwrap();
        assert_eq!(jester.model, "provider/model-a");
        assert_eq!(jester.thinking, "max");
        let worker = ModelConfig::parse(CONFIG, "frontend-worker").unwrap();
        assert_eq!(worker.model, "provider/org/model-b:free");
        assert_eq!(worker.thinking, "xhigh");
    }

    #[test]
    fn rejects_missing_or_invalid_values_without_defaults() {
        assert!(ModelConfig::parse(CONFIG, "alfred").is_err());
        for fields in [
            "model = \"provider/model\"",
            "model = \"provider/model\"\nthinking = \"MAX\"",
            "model = \"provider/model\"\nthinking = 5",
            "model = \"/model\"\nthinking = \"high\"",
            "model = \"provider/\"\nthinking = \"high\"",
            "model = \"provider/model \"\nthinking = \"high\"",
            "model = \"unqualified\"\nthinking = \"high\"",
            "model =",
        ] {
            assert!(ModelConfig::parse(&format!("[agents.jester]\n{fields}"), "jester").is_err());
        }
    }
}
