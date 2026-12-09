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
    sync::{mpsc, oneshot, watch, Mutex},
};

use crate::{
    activation::{Activation, Boundary},
    db_actor::Db,
    history,
    live::{Delivery, Inbox, Registry, DEADLINE},
    pi::{safe_error, verify_startup, worker_state, Event, Messages},
    pi_rpc::{Record, Reply, Session},
    worker_io::{Request, Requests},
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
    InputBoundary {
        generation: i64,
        open: bool,
        boundary: Boundary,
        connection: u64,
        disconnect: watch::Receiver<()>,
        ack: oneshot::Sender<Result<Option<u64>>>,
    },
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
    messages: &'a mut Messages,
    generation: i64,
    pid: Option<u32>,
    stderr: Arc<Mutex<Vec<String>>>,
}

#[derive(Clone)]
pub(crate) struct Supervisor {
    db: Db,
    pub(crate) live: Registry,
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
            live: db.live.clone(),
            db,
            cwd,
            scope,
            socket,
            token,
            workers: Arc::default(),
        }
    }

    pub(crate) async fn input_boundary(
        &self,
        id: &str,
        generation: i64,
        open: bool,
        boundary: Boundary,
        connection: u64,
        disconnect: watch::Receiver<()>,
    ) -> Result<oneshot::Receiver<Result<Option<u64>>>> {
        let (ack, receipt) = oneshot::channel();
        self.workers
            .lock()
            .await
            .get(id)
            .context("worker exited")?
            .send(WorkerCommand::InputBoundary {
                generation,
                open,
                boundary,
                connection,
                disconnect,
                ack,
            })
            .map_err(|_| anyhow!("worker exited"))?;
        Ok(receipt)
    }

    pub(crate) fn spawn(&self, id: &str) {
        let supervisor = self.clone();
        let id = id.to_owned();
        tokio::spawn(async move {
            let _ = supervisor.run_task(&id).await;
        });
    }

    pub(crate) async fn dispatch(&self, value: &Value) {
        if value["action"] == "stale" {
            return;
        }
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
        let mut claimed = None;
        let mut messages = Messages::default();
        let outcome = self
            .run_task_inner(id, &mut commands, &mut claimed, &mut messages)
            .await;
        if let (Err(error), Some(generation)) = (&outcome, claimed) {
            let mut result = json!({
                "reason":"Pi worker supervisor failed",
                "error":safe_error(&error.to_string()),"task_id":id,"generation":generation,
            });
            messages.augment_supervisor_failure(&mut result);
            let failure = json!({"task_id":id,"generation":generation,"status":"needs_review","result":result});
            if let Ok(value) = self.db.call("finish", failure).await {
                self.dispatch(&value).await;
            }
        }
        self.workers.lock().await.remove(id);
        outcome
    }

    async fn run_task_inner(
        &self,
        id: &str,
        commands: &mut mpsc::UnboundedReceiver<WorkerCommand>,
        claimed: &mut Option<i64>,
        messages: &mut Messages,
    ) -> Result<()> {
        let started = self.db.call("start_task", json!({"task_id":id})).await?;
        if started["started"] != true {
            return Ok(());
        }
        *claimed = started["generation"].as_i64();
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
        let mut run = WorkerRun {
            id,
            messages,
            generation,
            pid: child.id(),
            stderr: capture_stderr(&mut child),
        };
        let outcome = self
            .run_worker(
                &mut run,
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
        run: &mut WorkerRun<'_>,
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
        let session = state.session;
        let exit = self
            .drive_worker(
                run,
                child,
                (&mut input, &mut output),
                commands,
                prompt,
                &session,
            )
            .await?;

        // Drain shutdown output so Pi cannot block on a full RPC pipe before exiting.
        drop(input);
        let status = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(line) = output.next_line().await? {
                if matches!(exit, WorkerExit::Settle { .. }) {
                    crate::pi::check_shutdown(&line)?;
                }
            }
            Ok::<_, anyhow::Error>(child.wait().await?)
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
            if final_status == "needs_review" {
                result["process_exit_code"] = json!(status.code());
                result["stderr"] = json!(run.stderr.lock().await.clone());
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
            .env("DOKANA_INPUT_BOUNDARIES", "1")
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
        run: &mut WorkerRun<'_>,
        child: &mut Child,
        pipes: (&mut ChildStdin, &mut Lines<BufReader<ChildStdout>>),
        commands: &mut mpsc::UnboundedReceiver<WorkerCommand>,
        prompt: String,
        session: &Session,
    ) -> Result<WorkerExit> {
        use tokio::time::Instant;
        let (input, output) = pipes;
        let mut activity = Activation::default();
        let mut lifecycle: Option<watch::Receiver<()>> = None;
        let mut command = Some(WorkerCommand::Prompt(prompt));
        let mut inbox: Option<Inbox> = None;
        let mut io = Requests::default();
        let mut new_activity_deadline = None;
        type Check = std::pin::Pin<Box<dyn std::future::Future<Output = Option<Delivery>> + Send>>;
        let mut checking: Option<Check> = None;
        let mut fence_deadline = None;
        let mut probe: Option<(u64, Instant)> = None;
        let mut verified = false;
        let mut fence: Option<oneshot::Sender<Result<Option<u64>>>> = None;
        let mut settlement = None;
        let mut prompt_pending = false;
        let mut prompt_reply_deadline = None;
        let mut compacting = false;
        let mut busy_transition = false;
        let mut busy_deadline = None;

        loop {
            if let Some(next) = command.take() {
                match next {
                    WorkerCommand::Prompt(message) => {
                        activity.prompt()?;
                        run.messages.reset_observation();
                        verified = false;
                        io.prompt(&message)?;
                        // Prompt preparation (including extension hooks and model-backed
                        // compaction) precedes `started`. Only bound the response once
                        // an independent Active proves that preparation finished.
                        prompt_pending = true;
                    }
                    WorkerCommand::InputBoundary {
                        generation,
                        open,
                        boundary,
                        connection,
                        disconnect,
                        ack,
                    } => {
                        let check =
                            if ack.is_closed() || generation != run.generation || fence.is_some() {
                                Err(anyhow!("stale worker input boundary"))
                            } else if open {
                                activity.active(&boundary, connection)
                            } else {
                                activity.before_idle(&boundary, connection)
                            };
                        if let Err(e) = check {
                            let _ = ack.send(Err(e));
                        } else if open {
                            lifecycle = Some(disconnect);
                            // ACK the hook first: Pi emits native agent_start only
                            // after it returns. Do not admit until stdout corroborates it.
                            inbox = None;
                            settlement = None;
                            verified = false;
                            checking = None;
                            io.seal();
                            io.invalidate_probe();
                            probe = None;
                            busy_transition = false;
                            busy_deadline = None;
                            new_activity_deadline.get_or_insert(Instant::now() + DEADLINE);
                            if prompt_pending {
                                prompt_reply_deadline.get_or_insert(Instant::now() + DEADLINE);
                            }
                            ack.send(Ok(Some(activity.epoch)))
                                .map_err(|_| anyhow!("Active waiter disconnected"))?;
                        } else {
                            // Pi is paused just BEFORE its final queue check. Seal admission,
                            // then let every already-written command complete in Pi first.
                            inbox = None;
                            checking = None;
                            io.seal();
                            fence = Some(ack);
                            fence_deadline = Some(Instant::now() + DEADLINE);
                        }
                    }
                    WorkerCommand::Finish => return Ok(WorkerExit::Finish),
                    WorkerCommand::Cancel => {
                        child.start_kill()?;
                        return Ok(WorkerExit::Cancelled);
                    }
                }
            }
            // No further writes once Pi settles. Commands already written may
            // still have out-of-order responses in stdout. Never carry the inbox
            // (or undelivered Pi queue) into a wait/resume prompt.
            if io.drained() {
                if let Some(ack) = fence.take() {
                    ack.send(Ok(None))
                        .map_err(|_| anyhow!("fence waiter disconnected"))?;
                    activity.confirm_fence()?;
                    fence_deadline = None;
                }
            }
            if settlement.is_some()
                && io.drained()
                && !io.writing()
                && !prompt_pending
                && probe.is_none()
                && !verified
            {
                ensure!(activity.proven(), "missing successful final input fence");
                io.probe(activity.epoch)?;
                probe = Some((activity.epoch, Instant::now() + DEADLINE));
            }
            if settlement.is_some() && verified {
                let (status, result) = settlement.take().unwrap();
                activity.parked();
                verified = false;
                let value = self
                    .settle_task(run, "completed", Value::Null, false)
                    .await?;
                match value["action"].as_str() {
                    Some("wait" | "resume") => (),
                    Some("stale") => return Ok(WorkerExit::Finish),
                    Some("exit") => return Ok(WorkerExit::Settle { status, result }),
                    _ => bail!("unexpected action from live Pi settlement"),
                }
            }
            // Keep timed-out IDs until their late replies arrive. In particular,
            // never resume a waiting worker with an old RPC still executing in Pi.
            // The caller has its own deadline; this barrier only gates settlement.
            // A caller's receipt deadline is not a reason to abort Pi at its
            // actionable boundary. A late reply may still release queued work.
            let expiry = fence_deadline
                .into_iter()
                .chain(new_activity_deadline)
                .chain(busy_deadline)
                .chain(prompt_reply_deadline)
                .chain(probe.map(|p| p.1))
                .min();
            tokio::select! {
                _ = async { lifecycle.as_mut().unwrap().changed().await }, if lifecycle.is_some() => bail!("worker lifecycle connection lost"),
                _ = async { tokio::time::sleep_until(expiry.unwrap()).await }, if expiry.is_some() => {
                    if new_activity_deadline.is_some_and(|d| d <= Instant::now()) { bail!("Pi activation start witness deadline exceeded"); }
                    bail!("Pi prompt, final probe or input fence reconciliation deadline exceeded; unconfirmed delivery status unknown");
                }
                res=io.write_chunk(input),if io.writing()=>{res?;}
                Some(delivery) = async { inbox.as_mut().unwrap().rx.recv().await }, if inbox.is_some() && !io.writing() && checking.is_none() => {
                    if io.full() {
                        delivery.not_sent("too many outstanding worker inputs");
                        continue;
                    }
                    // Recheck the authenticated caller and target in the DB actor
                    // immediately before admitting the write (cancel/wait fence).
                    checking = Some(Box::pin(delivery.authorized(self.db.clone(),run.generation)));
                }
                authorized = async { checking.as_mut().unwrap().await }, if checking.is_some() => {
                    checking = None;
                    if let Some(delivery)=authorized { io.input(delivery)?; }
                }
                line = output.next_line() => {
                    let Some(line) = line? else {
                        let status = child.try_wait()?.and_then(|status| status.code());
                        let stderr = run.stderr.lock().await.join(" | ");
                        return Err(anyhow!("Pi worker {:?} RPC stdout closed (exit code {:?}); stderr: {}", run.pid, status, if stderr.is_empty() { "<empty>" } else { &stderr }));
                    };
                    let event = match io.decode(&line, run.messages)? {
                        Record::Event(event) => event,
                        Record::Response(id, request, reply) => {
                            match (request, reply) {
                            (Request::Input(delivery), Reply::Input(outcome)) => delivery.respond(&id, outcome),
                            (Request::Prompt, Reply::Started) => {
                                prompt_pending = false;
                                prompt_reply_deadline = None;
                                if activity.awaiting_start() { new_activity_deadline.get_or_insert(Instant::now() + DEADLINE); }
                            },
                            (Request::Probe(epoch), Reply::State(state)) => {
                                probe = None;
                                if settlement.is_some() && epoch == activity.epoch {
                                    if state.idle_for(session)? && activity.proven() {
                                        verified = true;
                                    } else {
                                        // The candidate is no longer final. A real Active cancels
                                        // this transition deadline; don't limit the subsequent run.
                                        settlement = None;
                                        busy_transition = true;
                                        busy_deadline = (!compacting).then(|| Instant::now() + DEADLINE);
                                    }
                                }
                            }
                            _ => bail!("inconsistent Pi RPC metadata"),
                            }
                            continue;
                        }
                    };
                    match event {
                        Event::CompactionStarted => {
                            compacting = true;
                            busy_deadline = None;
                        }
                        Event::CompactionEnded => {
                            compacting = false;
                            if busy_transition { busy_deadline = Some(Instant::now() + DEADLINE); }
                        }
                        Event::AgentStarted => {
                            activity.observed_start()?;
                            if activity.admitting() { inbox=Some(self.live.open(run.id,run.generation,activity.epoch)); }
                            if !activity.awaiting_start() { new_activity_deadline=None; }
                            settlement=None;
                            verified=false;
                        }
                        Event::Settled => {
                            if activity.settled_epoch()?.is_none(){new_activity_deadline.get_or_insert(Instant::now()+DEADLINE);continue;}
                            inbox = None;
                            checking=None;
                            io.seal();new_activity_deadline=None;
                            if !io.drained() && fence_deadline.is_none(){fence_deadline=Some(Instant::now()+DEADLINE);}
                            let diagnostic = run.stderr.lock().await.clone();
                            settlement = Some(run.messages.result(run.id, run.generation, run.pid, &diagnostic));
                        }
                        Event::Other => (),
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
