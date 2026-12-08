use anyhow::{anyhow, Context, Result};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::Read,
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    net::{UnixListener, UnixStream},
    process::Command,
};

use crate::{db_actor::Db, protocol, worker::Supervisor};

fn scope(cwd: &Path, session: &str) -> Result<String> {
    let canonical = cwd
        .canonicalize()
        .with_context(|| format!("canonicalize {}", cwd.display()))?;
    let mut h = Sha256::new();
    for part in [canonical.to_string_lossy().as_bytes(), session.as_bytes()] {
        h.update((part.len() as u64).to_be_bytes());
        h.update(part);
    }
    Ok(hex::encode(h.finalize()))
}

pub(crate) async fn serve(cwd: PathBuf, session: String) -> Result<()> {
    let scope = scope(&cwd, &session)?;
    let base = env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")))
        .unwrap_or(env::temp_dir())
        .join("dokana")
        .join(&scope);
    fs::create_dir_all(&base)?;
    fs::set_permissions(&base, fs::Permissions::from_mode(0o700))?;
    // Unix socket paths are capped near 108 bytes; keep the long state path out of it.
    let sock = env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(env::temp_dir)
        .join(format!("dokana-{scope}.sock"));
    let token_path = base.join("token");
    if env::var_os("DOKANA_DAEMON").is_none() {
        if sock.exists() && UnixStream::connect(&sock).await.is_ok() {
            let token = fs::read_to_string(&token_path)?;
            println!("{}", json!({"socket":sock,"token":token.trim()}));
            return Ok(());
        }
        let exe = env::current_exe()?;
        Command::new(exe)
            .arg("serve")
            .arg("--cwd")
            .arg(&cwd)
            .arg("--session")
            .arg(&session)
            .env("DOKANA_DAEMON", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        for _ in 0..100 {
            if sock.exists() {
                if let Ok(token) = fs::read_to_string(&token_path) {
                    if UnixStream::connect(&sock).await.is_ok() {
                        println!("{}", json!({"socket":sock,"token":token.trim()}));
                        return Ok(());
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        return Err(anyhow!("daemon did not become ready"));
    }
    let lock = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(base.join("daemon.lock"))
        .context("open daemon lock")?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(anyhow!("scope daemon already running"));
    }
    if sock.exists() {
        fs::remove_file(&sock)?;
    }
    let mut random = [0u8; 32];
    fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
    let token = hex::encode(random);
    fs::write(&token_path, &token)?;
    fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600))?;

    let db = Db::start(base.join("journal.sqlite"));
    db.call("recover", json!({})).await?;
    let listener = UnixListener::bind(&sock)?;
    fs::set_permissions(&sock, fs::Permissions::from_mode(0o600))?;
    let workers = Supervisor::new(db.clone(), cwd, sock, token.clone());
    let _lock = lock;
    loop {
        let (stream, _) = listener.accept().await?;
        let db = db.clone();
        let token = token.clone();
        let workers = workers.clone();
        tokio::spawn(async move {
            let _ = protocol::client(stream, &db, &token, &workers).await;
        });
    }
}

pub(crate) async fn watch(cwd: PathBuf, session: String, credential_file: PathBuf) -> Result<()> {
    let metadata = fs::symlink_metadata(&credential_file).context("inspect viewer credential")?;
    if !metadata.is_file()
        || metadata.permissions().mode() & 0o777 != 0o600
        || metadata.uid() != unsafe { libc::geteuid() }
    {
        anyhow::bail!("viewer credential must be an owner-only regular file");
    }
    let parent = credential_file
        .parent()
        .ok_or_else(|| anyhow!("credential directory missing"))?;
    let parent_metadata = fs::symlink_metadata(parent)?;
    if !parent_metadata.is_dir()
        || parent_metadata.permissions().mode() & 0o777 != 0o700
        || parent_metadata.uid() != unsafe { libc::geteuid() }
    {
        anyhow::bail!("viewer credential directory must be owner-only");
    }
    use std::os::unix::fs::OpenOptionsExt;
    let mut credential_handle = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&credential_file)
        .context("open viewer credential without following symlinks")?;
    let file_metadata = credential_handle.metadata()?;
    if !file_metadata.is_file()
        || file_metadata.permissions().mode() & 0o777 != 0o600
        || file_metadata.uid() != unsafe { libc::geteuid() }
        || file_metadata.len() > 256
    {
        anyhow::bail!("viewer credential must be an owner-only regular file");
    }
    use std::io::Read;
    let mut credential = String::new();
    credential_handle.read_to_string(&mut credential)?;
    fs::remove_file(&credential_file).context("consume viewer credential")?;
    let viewer_token = credential.trim();
    if viewer_token.is_empty() || viewer_token.len() > 256 {
        anyhow::bail!("invalid viewer credential");
    }
    let socket = socket_path(&cwd, &session)?;
    if !socket.exists() {
        anyhow::bail!("engine is not running for this session");
    }
    let socket = socket.to_string_lossy().into_owned();
    let stream = UnixStream::connect(&socket).await?;
    let (read, mut write) = stream.into_split();
    let mut lines = tokio::io::BufReader::new(read).lines();
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    write.write_all(serde_json::to_string(&json!({"jsonrpc":"2.0","id":1,"method":"hello","params":{"role":"viewer","token":viewer_token}}))?.as_bytes()).await?;
    write.write_all(b"\n").await?;
    let line = lines
        .next_line()
        .await?
        .ok_or_else(|| anyhow!("viewer hello disconnected"))?;
    let response: serde_json::Value = serde_json::from_str(&line)?;
    if response.get("error").is_some() {
        return Err(anyhow!("viewer authentication rejected"));
    }
    let read = lines.into_inner().into_inner();
    let stream = write
        .reunite(read)
        .map_err(|_| anyhow!("failed to reunite viewer connection"))?;
    crate::viewer::run(stream, viewer_token.to_owned()).await
}

fn socket_path(cwd: &Path, session: &str) -> Result<PathBuf> {
    let digest = scope(cwd, session)?;
    Ok(env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(env::temp_dir)
        .join(format!("dokana-{digest}.sock")))
}
