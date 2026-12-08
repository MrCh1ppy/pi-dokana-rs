use anyhow::{anyhow, Context, Result};
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::Sha256;
use std::{
    collections::HashMap, env, os::unix::process::CommandExt, path::PathBuf, process::Stdio,
    sync::Arc, time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{mpsc, Mutex},
};

use crate::{
    db_actor::Db,
    pi::{pi_result, safe_error, Event, Messages},
};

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
    pub(crate) fn new(db: Db, cwd: PathBuf, socket: PathBuf, token: String) -> Self {
        Self {
            db,
            cwd,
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
        let outcome = self.run_task_inner(id).await;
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

    async fn run_task_inner(&self, id: &str) -> Result<()> {
        let started = self.db.call("start_task", json!({"task_id":id})).await?;
        if started["started"] != true {
            return Ok(());
        }
        let generation = started["generation"].as_i64().unwrap_or(1);
        let mut child = self.worker_command(id, generation)?.spawn()?;
        let run = WorkerRun {
            id,
            generation,
            pid: child.id(),
            stderr: capture_stderr(&mut child),
        };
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
        let (sender, mut commands) = mpsc::unbounded_channel();
        self.workers.lock().await.insert(id.to_owned(), sender);
        let prompt = started["prompt"].as_str().unwrap_or_default().to_owned();
        let exit = self
            .drive_worker(
                &run,
                &mut child,
                &mut input,
                &mut output,
                &mut commands,
                prompt,
            )
            .await?;

        // Close stdin but keep stdout and the command receiver alive until the child exits.
        drop(input);
        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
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
            self.settle_task(&run, &final_status, result).await?;
        }
        Ok(())
    }

    fn worker_command(&self, id: &str, generation: i64) -> Result<Command> {
        let bridge = env::var_os("DOKANA_WORKER_EXTENSION")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("extensions/worker-bridge.ts")
            });
        let mut cmd = Command::new(env::var_os("DOKANA_PI").unwrap_or_else(|| "pi".into()));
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
            .env("DOKANA_SOCKET", &self.socket)
            .env("DOKANA_TOKEN", worker_token(&self.token, id, generation)?)
            .env("DOKANA_WORKER_ID", id)
            .env("DOKANA_GENERATION", generation.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd.arg("--model").arg(
            env::var_os("DOKANA_MODEL").unwrap_or_else(|| "kimi-coding/kimi-for-coding".into()),
        );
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
        let mut tool_activity = crate::pi::ToolActivityTracker::default();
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
                        let status = child.wait().await?;
                        let stderr = run.stderr.lock().await.join(" | ");
                        return Err(anyhow!("Pi worker {:?} RPC stdout closed (exit code {:?}); stderr: {}", run.pid, status.code(), if stderr.is_empty() { "<empty>" } else { &stderr }));
                    };
                    for activity in tool_activity.receive(&line) {
                        // Tool names are mapped to fixed summaries. Arguments and
                        // results remain inside the worker process.
                        let _ = self.db.call("viewer_activity", json!({
                            "task_id":run.id,
                            "kind":activity.kind,
                            "payload":activity.payload,
                            "call_id":activity.call_id,
                            "duration_ms":activity.duration_ms,
                            "outcome":activity.outcome,
                        })).await;
                    }
                    if let Event::Settled { message, aborted } = messages.receive(&line)? {
                        let diagnostic = run.stderr.lock().await.clone();
                        let (status, result) = pi_result(message, aborted, run.id, run.generation, run.pid, &diagnostic);
                        let runtime = self.db.call("task_runtime", json!({"task_id":run.id})).await?;
                        if runtime["wait_request_id"].as_str().is_some() {
                            let value = self.settle_task(run, &status, result).await?;
                            if value["action"] == "stale" {
                                return Ok(WorkerExit::Finish);
                            }
                        } else {
                            return Ok(WorkerExit::Settle { status, result });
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

    async fn settle_task(&self, run: &WorkerRun<'_>, status: &str, result: Value) -> Result<Value> {
        let params = json!({
            "worker_id":run.id,"generation":run.generation,"status":status,"result":result,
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
