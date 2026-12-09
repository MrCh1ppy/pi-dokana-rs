use anyhow::{anyhow, bail, ensure, Context, Result};
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::Sha256;
use std::{
    collections::HashMap,
    env,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{mpsc, Mutex},
};

use crate::{
    db_actor::Db,
    history,
    pi::{pi_result, safe_error, verify_startup, worker_state, Event, Messages},
};

fn default_worker_bridge(engine: &Path) -> Result<PathBuf> {
    let dir = engine.parent().context("engine has no parent directory")?;
    // Installed layout: bin/dokana-engine. Source builds: target/{debug,release}/dokana-engine.
    [dir.parent(), dir.parent().and_then(Path::parent)]
        .into_iter()
        .flatten()
        .map(|root| root.join("extensions/worker-bridge.ts"))
        .find(|bridge| bridge.is_file())
        .with_context(|| {
            format!(
                "cannot find extensions/worker-bridge.ts relative to {}; set DOKANA_WORKER_EXTENSION",
                engine.display()
            )
        })
}

#[cfg(test)]
#[test]
fn worker_bridge_resolves_from_package_and_source_build() -> Result<()> {
    let root = tempfile::tempdir()?;
    let bridge_dir = root.path().join("extensions");
    let bridge = bridge_dir.join("worker-bridge.ts");
    let installed = root.path().join("bin/dokana-engine");
    let source = root.path().join("target/debug/dokana-engine");
    assert!(default_worker_bridge(&installed).is_err());
    std::fs::create_dir(bridge_dir)?;
    std::fs::write(&bridge, "")?;
    assert_eq!(default_worker_bridge(&installed)?, bridge);
    assert_eq!(default_worker_bridge(&source)?, bridge);
    Ok(())
}

#[derive(Deserialize)]
struct TaskStart {
    prompt: String,
    generation: i64,
    session_key: String,
    resume: bool,
    session_file: Option<String>,
    spec: TaskSpec,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskSpec {
    identity: String,
    model: String,
    thinking: String,
}

impl TaskSpec {
    fn validate(&self) -> Result<()> {
        ensure!(
            !self.identity.trim().is_empty() && !self.identity.chars().any(char::is_control),
            "invalid task identity"
        );
        ensure!(
            self.model.split_once('/').is_some_and(|(provider, id)| {
                !provider.is_empty() && !provider.starts_with('-') && !id.is_empty()
            }) && !self
                .model
                .chars()
                .any(|c| c.is_whitespace() || c.is_control()),
            "task model must be a provider/model ID"
        );
        ensure!(
            matches!(
                self.thinking.as_str(),
                "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
            ),
            "invalid task thinking level"
        );
        Ok(())
    }
}

enum WorkerCommand {
    Prompt(String),
    Finish,
    Cancel,
}

enum WorkerExit {
    Finish,
    Cancelled,
    Settle { status: String, result: Value },
}

struct WorkerRun<'a> {
    id: &'a str,
    generation: i64,
    pid: Option<u32>,
    stderr: Arc<Mutex<Vec<String>>>,
}

#[derive(Clone)]
pub(crate) struct Supervisor {
    db: Db,
    cwd: PathBuf,
    scope: PathBuf,
    socket: PathBuf,
    token: String,
    workers: Arc<Mutex<HashMap<String, mpsc::UnboundedSender<WorkerCommand>>>>,
}

pub(crate) fn worker_token(secret: &str, worker_id: &str, generation: i64) -> Result<String> {
    let key = hex::decode(secret).context("invalid daemon token")?;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(&key).map_err(|_| anyhow!("invalid worker token key"))?;
    let generation = generation.to_be_bytes();
    for part in [worker_id.as_bytes(), generation.as_slice()] {
        mac.update(&(part.len() as u64).to_be_bytes());
        mac.update(part);
    }
    Ok(hex::encode(mac.finalize().into_bytes()))
}

impl Supervisor {
    pub(crate) fn new(
        db: Db,
        cwd: PathBuf,
        scope: PathBuf,
        socket: PathBuf,
        token: String,
    ) -> Self {
        Self {
            db,
            cwd,
            scope,
            socket,
            token,
            workers: Arc::default(),
        }
    }

    pub(crate) fn spawn(&self, id: &str) {
        let supervisor = self.clone();
        let id = id.to_owned();
        tokio::spawn(async move {
            let _ = supervisor.run_task(&id).await;
        });
    }

    pub(crate) async fn dispatch(&self, value: &Value) {
        let ids = value["resume"].as_array().cloned().unwrap_or_default();
        let map = self.workers.lock().await;
        for id in ids.iter().filter_map(Value::as_str) {
            if let Some(sender) = map.get(id) {
                let command = if matches!(value["action"].as_str(), Some("finish" | "stale"))
                    && value["worker_id"] == id
                {
                    WorkerCommand::Finish
                } else if value["action"] == "cancel" && value["worker_id"] == id {
                    WorkerCommand::Cancel
                } else {
                    WorkerCommand::Prompt("A task you were waiting for has settled. Call wait again with its original request_id to consume the result.".into())
                };
                let _ = sender.send(command);
            }
        }
        if matches!(value["action"].as_str(), Some("finish" | "stale"))
            && !ids
                .iter()
                .any(|id| id.as_str() == value["worker_id"].as_str())
        {
            if let Some(id) = value["worker_id"].as_str() {
                if let Some(sender) = map.get(id) {
                    let _ = sender.send(WorkerCommand::Finish);
                }
            }
        }
        if value["action"] == "cancel" {
            if let Some(id) = value["worker_id"].as_str() {
                if !ids.iter().any(|x| x.as_str() == Some(id)) {
                    if let Some(sender) = map.get(id) {
                        let _ = sender.send(WorkerCommand::Cancel);
                    }
                }
            }
        }
    }

    async fn run_task(&self, id: &str) -> Result<()> {
        let (sender, mut commands) = mpsc::unbounded_channel();
        {
            let mut workers = self.workers.lock().await;
            if workers.contains_key(id) {
                return Ok(());
            }
            workers.insert(id.to_owned(), sender);
        }
        let outcome = self.run_task_inner(id, &mut commands).await;
        if let Err(error) = &outcome {
            if let Ok(status) = self.db.call("task_runtime", json!({"task_id":id})).await {
                if status["status"] == "running" || status["status"] == "waiting" {
                    let generation = status["generation"].as_i64().unwrap_or_default();
                    let result = json!({
                        "reason":"Pi worker supervisor failed",
                        "error":safe_error(&error.to_string()),"task_id":id,"generation":generation,
                    });
                    if let Ok(value) = self.db.call("finish", json!({"task_id":id,"generation":generation,"status":"needs_review","result":result})).await {
                        self.dispatch(&value).await;
                    }
                }
            }
        }
        self.workers.lock().await.remove(id);
        outcome
    }

    async fn run_task_inner(
        &self,
        id: &str,
        commands: &mut mpsc::UnboundedReceiver<WorkerCommand>,
    ) -> Result<()> {
        let started = self.db.call("start_task", json!({"task_id":id})).await?;
        if started["started"] != true {
            return Ok(());
        }
        let TaskStart {
            prompt,
            generation,
            session_key,
            resume,
            session_file,
            spec,
        } = serde_json::from_value(started).context("invalid persisted task launch parameters")?;
        spec.validate()?;
        let (scope, cwd) = (self.scope.clone(), self.cwd.clone());
        let (path, expected_session_id) = tokio::task::spawn_blocking(move || {
            history::prepare_history(&scope, &session_key, &cwd, resume, session_file.as_deref())
        })
        .await??;
        if matches!(
            commands.try_recv(),
            Ok(WorkerCommand::Cancel | WorkerCommand::Finish)
        ) {
            return Ok(());
        }
        let mut child = self.worker_command(id, generation, &spec, &path)?.spawn()?;
        let run = WorkerRun {
            id,
            generation,
            pid: child.id(),
            stderr: capture_stderr(&mut child),
        };
        let outcome = self
            .run_worker(
                &run,
                &mut child,
                commands,
                prompt,
                &spec,
                &path,
                expected_session_id.as_deref(),
            )
            .await;
        if outcome.is_err() {
            // kill().await also reaps. Fallback publication must not rely on kill_on_drop.
            child.kill().await.context("stop failed Pi worker")?;
        }
        outcome
    }

    async fn run_worker(
        &self,
        run: &WorkerRun<'_>,
        child: &mut Child,
        commands: &mut mpsc::UnboundedReceiver<WorkerCommand>,
        prompt: String,
        spec: &TaskSpec,
        path: &Path,
        expected_session_id: Option<&str>,
    ) -> Result<()> {
        let mut input = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("worker stdin unavailable"))?;
        let mut output = BufReader::new(
            child
                .stdout
                .take()
                .ok_or_else(|| anyhow!("worker stdout unavailable"))?,
        )
        .lines();
        // Pi can silently clamp --thinking. Do not send any prompt until it confirms both values.
        let startup = tokio::select! {
            biased;
            next = commands.recv() => match next {
                Some(WorkerCommand::Cancel | WorkerCommand::Finish) => {
                    child.kill().await?;
                    return Ok(());
                },
                _ => bail!("unexpected worker command before startup completed"),
            },
            result = tokio::time::timeout(Duration::from_secs(10), worker_state(&mut input, &mut output)) => {
                result.context("Pi timed out answering startup get_state").and_then(|state| state)
            }
        };
        let state = match startup {
            Ok(state) => state,
            Err(error) => {
                let stderr = run.stderr.lock().await.join(" | ");
                bail!("{error}; Pi worker stderr: {stderr}");
            }
        };
        verify_startup(
            &state,
            &spec.model,
            &spec.thinking,
            path,
            expected_session_id,
        )?;
        let exit = self
            .drive_worker(run, child, &mut input, &mut output, commands, prompt)
            .await?;

        // Drain shutdown output so Pi cannot block on a full RPC pipe before exiting.
        drop(input);
        let status = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                status = child.wait() => status,
                _ = async { while let Ok(Some(_)) = output.next_line().await {} } => child.wait().await,
            }
        })
            .await
            .map_err(|_| {
                anyhow!(
                    "Pi worker {:?} did not exit after RPC stdin closed",
                    run.pid
                )
            })??;
        if matches!(exit, WorkerExit::Cancelled) {
            return Ok(());
        }
        if !status.success() {
            let stderr = run.stderr.lock().await.join(" | ");
            return Err(anyhow!(
                "Pi worker {:?} exited with status {:?}; stderr: {}",
                run.pid,
                status.code(),
                if stderr.is_empty() {
                    "<empty>"
                } else {
                    &stderr
                }
            ));
        }
        if let WorkerExit::Settle {
            status: final_status,
            mut result,
        } = exit
        {
            if let Some(details) = result.as_object_mut() {
                details.insert("process_exit_code".into(), json!(status.code()));
                if final_status == "needs_review" {
                    details.insert("stderr".into(), json!(run.stderr.lock().await.clone()));
                }
            }
            let value = self.settle_task(run, &final_status, result, true).await?;
            ensure!(
                matches!(value["action"].as_str(), Some("finish" | "stale")),
                "store did not finish the exited Pi worker"
            );
        }
        Ok(())
    }

    fn worker_command(
        &self,
        id: &str,
        generation: i64,
        spec: &TaskSpec,
        path: &Path,
    ) -> Result<Command> {
        let bridge = match env::var_os("DOKANA_WORKER_EXTENSION") {
            Some(path) => PathBuf::from(path),
            None => default_worker_bridge(&env::current_exe()?)?,
        };
        let mut cmd = Command::new(env::var_os("DOKANA_PI").unwrap_or_else(|| "pi".into()));
        ensure!(path.to_str().is_some(), "Pi requires a UTF-8 session path");
        cmd.current_dir(&self.cwd)
            .arg("--mode")
            .arg("rpc")
            .arg("--no-extensions")
            .arg("-e")
            .arg(bridge)
            .arg("--no-builtin-tools")
            .arg("--no-mcp")
            .arg("--no-skills")
            .arg("--no-prompt-templates")
            .arg("--no-themes")
            .arg("--no-context-files")
            .arg("--no-approve")
            .arg("--session")
            .arg(path)
            .arg("--model")
            .arg(&spec.model)
            .arg("--thinking")
            .arg(&spec.thinking)
            .env("DOKANA_SOCKET", &self.socket)
            .env("DOKANA_TOKEN", worker_token(&self.token, id, generation)?)
            .env("DOKANA_WORKER_ID", id)
            .env("DOKANA_GENERATION", generation.to_string())
            .env("DOKANA_IDENTITY", &spec.identity)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let parent_pid = unsafe { libc::getpid() };
        unsafe {
            cmd.as_std_mut().pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() != parent_pid {
                    return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
                }
                Ok(())
            });
        }
        cmd.kill_on_drop(true);
        Ok(cmd)
    }

    async fn drive_worker(
        &self,
        run: &WorkerRun<'_>,
        child: &mut Child,
        input: &mut ChildStdin,
        output: &mut Lines<BufReader<ChildStdout>>,
        commands: &mut mpsc::UnboundedReceiver<WorkerCommand>,
        prompt: String,
    ) -> Result<WorkerExit> {
        let mut messages = Messages::default();
        let mut command = Some(WorkerCommand::Prompt(prompt));
        loop {
            if let Some(next) = command.take() {
                match next {
                    WorkerCommand::Prompt(message) => messages.prompt(input, message).await?,
                    WorkerCommand::Finish => return Ok(WorkerExit::Finish),
                    WorkerCommand::Cancel => {
                        child.start_kill()?;
                        return Ok(WorkerExit::Cancelled);
                    }
                }
            }
            tokio::select! {
                line = output.next_line() => {
                    let Some(line) = line? else {
                        let status = child.try_wait()?.and_then(|status| status.code());
                        let stderr = run.stderr.lock().await.join(" | ");
                        return Err(anyhow!("Pi worker {:?} RPC stdout closed (exit code {:?}); stderr: {}", run.pid, status, if stderr.is_empty() { "<empty>" } else { &stderr }));
                    };
                    if let Event::Settled { message, aborted } = messages.receive(&line)? {
                        let diagnostic = run.stderr.lock().await.clone();
                        let (status, result) = pi_result(message, aborted, run.id, run.generation, run.pid, &diagnostic);
                        let runtime = self.db.call("task_runtime", json!({"task_id":run.id})).await?;
                        if !runtime["wait_request_id"].is_string() {
                            return Ok(WorkerExit::Settle { status, result });
                        }
                        // Observe the wait, never submit a terminal result from a live process.
                        let value = self.settle_task(run, "completed", Value::Null, false).await?;
                        match value["action"].as_str() {
                            Some("wait" | "resume") => (),
                            Some("stale") => return Ok(WorkerExit::Finish),
                            Some("exit") => return Ok(WorkerExit::Settle { status, result }),
                            _ => bail!("unexpected action from live Pi settlement"),
                        }
                    }
                }
                next = commands.recv() => match next {
                    Some(next) => command = Some(next),
                    None => return Err(anyhow!("worker runtime was disconnected")),
                }
            }
        }
    }

    async fn settle_task(
        &self,
        run: &WorkerRun<'_>,
        status: &str,
        result: Value,
        exited: bool,
    ) -> Result<Value> {
        let params = json!({
            "worker_id":run.id,"generation":run.generation,"status":status,"result":result,"exited":exited,
        });
        let value = self.db.call("settled", params).await?;
        self.dispatch(&value).await;
        Ok(value)
    }
}

fn capture_stderr(child: &mut Child) -> Arc<Mutex<Vec<String>>> {
    let stderr_log = Arc::new(Mutex::new(Vec::new()));
    if let Some(stderr) = child.stderr.take() {
        let stderr_log = stderr_log.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = safe_error(&line);
                let mut log = stderr_log.lock().await;
                if log.len() == 8 {
                    log.remove(0);
                }
                log.push(line);
            }
        });
    }
    stderr_log
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn launch_spec_accepts_values_not_extra_flags() {
        let mut spec = TaskSpec {
            identity: "generic".into(),
            model: "provider/exact".into(),
            thinking: "max".into(),
        };
        assert!(spec.validate().is_ok());
        spec.thinking = "--no-session".into();
        assert!(spec.validate().is_err());
        spec.thinking = "high".into();
        spec.model = "--mode/rpc".into();
        assert!(spec.validate().is_err());
        assert!(serde_json::from_value::<TaskSpec>(json!({
            "identity":"generic","model":"provider/exact","thinking":"high","env":{"X":"Y"}
        }))
        .is_err());
    }
}
