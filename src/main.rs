use anyhow::{anyhow, Result};
use std::{env, path::PathBuf};

mod daemon;
mod db_actor;
mod pi;
mod protocol;
mod store;
mod viewer;
mod viewer_stream;
#[cfg(test)]
mod viewer_stream_tests;
mod worker;

#[cfg(test)]
mod tests;

#[tokio::main]
async fn main() -> Result<()> {
    let mut a = env::args().skip(1);
    match a.next().as_deref() {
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
        Some("watch") => {
            let mut cwd = None;
            let mut session = None;
            let mut viewer_credential_file = None;
            while let Some(k) = a.next() {
                match k.as_str() {
                    "--cwd" => cwd = a.next().map(PathBuf::from),
                    "--session" => session = a.next(),
                    "--viewer-credential-file" => {
                        viewer_credential_file = a.next().map(PathBuf::from)
                    }
                    _ => return Err(anyhow!("unknown argument {k}")),
                }
            }
            daemon::watch(
                cwd.ok_or_else(|| anyhow!("--cwd required"))?,
                session.ok_or_else(|| anyhow!("--session required"))?,
                viewer_credential_file
                    .ok_or_else(|| anyhow!("--viewer-credential-file required"))?,
            )
            .await
        }
        _ => Err(anyhow!(
            "usage: dokana-engine serve|watch --cwd PATH --session ID"
        )),
    }
}
