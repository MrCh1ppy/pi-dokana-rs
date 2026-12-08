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

use crate::{db_actor::Db, history::create_private_dir, protocol, worker::Supervisor};

fn scope(cwd: &Path, session: &str) -> Result<String> {
    let mut h = Sha256::new();
    let cwd = cwd
        .to_str()
        .context("Pi requires a UTF-8 working directory")?;
    for part in [cwd.as_bytes(), session.as_bytes()] {
        h.update((part.len() as u64).to_be_bytes());
        h.update(part);
    }
    Ok(hex::encode(h.finalize()))
}

pub(crate) async fn serve(cwd: PathBuf, session: String) -> Result<()> {
    let cwd = cwd
        .canonicalize()
        .with_context(|| format!("canonicalize {}", cwd.display()))?;
    anyhow::ensure!(cwd.is_dir(), "Pi working directory is not a directory");
    let scope = scope(&cwd, &session)?;
    let state = env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")))
        .unwrap_or(env::temp_dir())
        .join("dokana");
    fs::create_dir_all(&state)?;
    let state = state.canonicalize()?;
    let meta = state.metadata()?;
    anyhow::ensure!(
        meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o022 == 0,
        "daemon state root must be owned by the daemon and not writable by others"
    );
    let base = state.join(&scope);
    create_private_dir(&base)?;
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

    let db = Db::start(base.join("journal.sqlite"), cwd.clone());
    db.call("recover", json!({})).await?;
    let listener = UnixListener::bind(&sock)?;
    fs::set_permissions(&sock, fs::Permissions::from_mode(0o600))?;
    let workers = Supervisor::new(db.clone(), cwd, base, sock, token.clone());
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
