use anyhow::{anyhow, Result};
use std::{env, path::PathBuf};

mod daemon;
mod db_actor;
mod model_config;
mod pi;
mod protocol;
mod store;
mod worker;

#[cfg(test)]
mod tests;

#[tokio::main]
async fn main() -> Result<()> {
    let mut a = env::args().skip(1);
    match a.next().as_deref() {
        Some("model-config") => {
            let role = match (a.next(), a.next()) {
                (Some(role), None) if !role.is_empty() => role,
                _ => return Err(anyhow!("usage: dokana-engine model-config ROLE")),
            };
            println!(
                "{}",
                serde_json::to_string(&model_config::ModelConfig::load(&role)?)?
            );
            Ok(())
        }
        Some("serve") => {
            let mut cwd = None;
            let mut session = None;
            while let Some(k) = a.next() {
                match k.as_str() {
                    "--cwd" => cwd = a.next().map(PathBuf::from),
                    "--session" => session = a.next(),
                    _ => return Err(anyhow!("unknown argument {k}")),
                }
            }
            daemon::serve(
                cwd.ok_or_else(|| anyhow!("--cwd required"))?,
                session.ok_or_else(|| anyhow!("--session required"))?,
            )
            .await
        }
        _ => Err(anyhow!(
            "usage: dokana-engine serve --cwd PATH --session ID | model-config ROLE"
        )),
    }
}
